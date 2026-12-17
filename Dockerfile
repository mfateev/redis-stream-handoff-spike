FROM python:3.12-slim

WORKDIR /spike
RUN pip install --no-cache-dir redis==6.4.0
COPY spike.py handoff.lua ./

CMD ["python", "-u", "spike.py"]
