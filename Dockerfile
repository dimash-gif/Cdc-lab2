FROM python:3.13-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1
COPY node.py .
EXPOSE 8000
CMD ["python", "node.py"]
