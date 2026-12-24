FROM python:3.13-slim
RUN pip install --no-cache-dir aiohttp==3.12.15 prometheus-client==0.26.0
COPY load.py /app/load.py
CMD ["python", "-u", "/app/load.py"]
