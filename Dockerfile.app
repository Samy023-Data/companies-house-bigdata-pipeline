FROM python:3.11-slim

WORKDIR /app

COPY requirements-app.txt ./
RUN pip install --no-cache-dir -r requirements-app.txt

COPY src ./src
COPY api ./api
COPY app ./app
COPY data/sample ./data/sample

EXPOSE 8000 8501

# Par défaut, démarre le cockpit interactif Streamlit (API FastAPI lançable via uvicorn api.main:app)
CMD ["streamlit", "run", "app/streamlit_app.py", "--server.port=8501", "--server.address=0.0.0.0"]
