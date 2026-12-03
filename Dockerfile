FROM python:3.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --upgrade pip \
    && pip install -r requirements.txt

# Fitur Data AWB (Playwright) sedang dimatikan, jadi Chromium tidak dipasang.
# Kalau dinyalakan lagi: tambahkan `playwright` di requirements.txt, lalu di sini:
#   apt-get install libatomic1 + `python -m playwright install --with-deps chromium`

COPY . .
RUN mkdir -p tmp downloads uploads

EXPOSE 5000

CMD ["gunicorn", "app:app", "--bind", "0.0.0.0:5000", "--workers", "2", "--timeout", "300"]
