FROM python:3.14-slim

# print logs right away, don't keep them in a buffer
ENV PYTHONUNBUFFERED=1

WORKDIR /app

# run as a non-root user; /data is owned by it, so a new named volume gets the same owner
RUN groupadd -r app && useradd --no-log-init -r -g app app \
    && mkdir /data && chown app:app /data

COPY app.py .

USER app:app

# receiver in net mode listens here
EXPOSE 8000

# ENTRYPOINT is fixed, CMD (role + mode) can be replaced at `docker run`
ENTRYPOINT ["python", "app.py"]
CMD ["receiver", "net"]
