FROM python:3.14-slim
ENV OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --only-binary=:all: --disable-pip-version-check --no-cache-dir -r requirements.txt && pip check
COPY detector.py service.py benchmark.py test_detector.py smoke.py ./
USER 10001:10001
EXPOSE 8000
CMD ["python", "-m", "uvicorn", "service:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log"]
