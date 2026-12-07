FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
RUN apt-get update \
     && apt-get install -y --no-install-recommends libatomic1 xvfb xauth \
     && rm -rf /var/lib/apt/lists/*
RUN python -m playwright install --with-deps chromium

COPY email_finder.py web_app.py drop_status_web.py ./
COPY templates/ templates/
COPY drop_status_static/ drop_status_static/
COPY domain_availability_checker/airtable_donor_status.py domain_availability_checker/instant_bulk_to_sheets.py domain_availability_checker/netim_bulk_to_sheets.py domain_availability_checker/rdap_availability_worker.py ./domain_availability_checker/

EXPOSE 10000

CMD ["xvfb-run", "-a", "gunicorn", "web_app:app", \
     "--bind", "0.0.0.0:10000", \
     "--workers", "1", \
     "--threads", "8", \
     "--timeout", "0", \
     "--keep-alive", "75", \
     "--worker-tmp-dir", "/dev/shm"]
