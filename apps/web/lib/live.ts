import { z } from "zod";
import { useEffect, useState } from "react";
import {
  type Detail,
  type Snapshot,
  describe,
  runFor,
  stateFor,
  ws,
} from "./api";

const ready = z.object({ type: z.literal("ready") });

export type Session = { token: string; initial: Snapshot };

export function useLive(
  session: Session | null,
  selected: string,
  refresh: number,
) {
  const [snapshot, setSnapshot] = useState<{
    session: Session;
    data: Snapshot;
  } | null>(null);
  const [detail, setDetail] = useState<{
    session: Session;
    data: Detail;
  } | null>(null);
  const [channel, setChannel] = useState("Connecting");
  const [error, setError] = useState("");
  const state = session
    ? snapshot?.session === session
      ? snapshot.data
      : session.initial
    : null;
  useEffect(() => {
    if (!session) return;
    let socket: WebSocket;
    let reconnect: number | undefined;
    let backoff = 500;
    let tick: number | undefined;
    let ack: number | undefined;
    let again = false,
      running = false;
    const abort = new AbortController();
    const { signal } = abort;
    const token = session.token;
    function dirty() {
      if (running) {
        again = true;
        return;
      }
      if (tick === undefined) tick = window.setTimeout(fetchLatest, 200);
    }
    async function fetchLatest() {
      tick = undefined;
      if (signal.aborted || !session) return;
      running = true;
      try {
        const [data, run] = await Promise.all([
          stateFor(token, signal),
          selected ? runFor(token, selected, signal) : null,
        ]);
        if (!signal.aborted) {
          setSnapshot({ session, data });
          setDetail(run ? { session, data: run } : null);
          setError("");
        }
      } catch (e) {
        if (!signal.aborted) setError(describe(e));
      } finally {
        running = false;
        if (again && !signal.aborted) {
          again = false;
          dirty();
        }
      }
    }
    function connect() {
      socket = new WebSocket(ws);
      socket.onopen = () => {
        if (signal.aborted) return;
        socket.send(JSON.stringify({ token }));
        ack = window.setTimeout(() => socket.close(), 5000);
      };
      // A Pub/Sub message is only an invalidation. Never display untrusted
      // socket contents or assume delivery order across worker replicas.
      socket.onmessage = (message) => {
        if (signal.aborted) return;
        if (ack !== undefined) {
          try {
            if (
              typeof message.data !== "string" ||
              !ready.safeParse(JSON.parse(message.data) as unknown).success
            )
              return;
          } catch {
            return;
          }
          window.clearTimeout(ack);
          ack = undefined;
          backoff = 500;
          setChannel("Live");
        }
        dirty();
      };
      socket.onclose = (event) => {
        if (signal.aborted) return;
        window.clearTimeout(ack);
        setChannel("Polling");
        if (event.code === 1008) return;
        reconnect = window.setTimeout(connect, backoff);
        backoff = Math.min(15000, backoff * 2);
      };
    }
    connect();
    void fetchLatest();
    const fallback = window.setInterval(dirty, 12000);
    return () => {
      abort.abort();
      window.clearInterval(fallback);
      window.clearTimeout(tick);
      window.clearTimeout(reconnect);
      window.clearTimeout(ack);
      socket.close();
    };
  }, [session, selected, refresh]);
  return {
    state,
    channel: session ? channel : "Disconnected",
    error: session ? error : "",
    detail:
      detail && session === detail.session && detail.data.id === selected
        ? detail.data
        : null,
    reset() {
      setSnapshot(null);
      setDetail(null);
      setError("");
      setChannel("Connecting");
    },
  };
}
