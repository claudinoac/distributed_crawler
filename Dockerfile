from python:3.12-slim-trixie as base

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    POETRY_VERSION=1.8.3 \
    POETRY_NO_INTERACTION=1 \
    POETRY_VIRTUALENVS_CREATE=false

RUN pip install --upgrade pip poetry
RUN mkdir /code
COPY pyproject.toml /code
WORKDIR /code
RUN poetry install --no-root --only main
COPY *.py /code

EXPOSE 8000
EXPOSE 9000

