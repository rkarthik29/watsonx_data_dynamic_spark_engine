# watsonx.data Dynamic Spark demo – container for IBM Cloud Code Engine (or any Docker host).
# Credentials are NOT in the image: set APP_PASSWORD / WXD_SHARED_* as environment variables
# (a Code Engine secret). See "Deploy to IBM Cloud Code Engine" in README.md.
FROM python:3.14-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY . .
RUN useradd --create-home --uid 1001 app && chown -R app /app
USER 1001

# Code Engine sends traffic to $PORT (8080 by default)
ENV PORT=8080
EXPOSE 8080
HEALTHCHECK CMD python -c "import os,urllib.request; urllib.request.urlopen(f'http://127.0.0.1:{os.environ[\"PORT\"]}/_stcore/health')"
CMD ["sh", "-c", "exec streamlit run app.py --server.port=${PORT} --server.address=0.0.0.0 --server.headless=true --browser.gatherUsageStats=false"]
