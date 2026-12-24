FROM docker.io/library/node:22-alpine

WORKDIR /app

COPY *.js ./
COPY idgen-client ./idgen-client

USER node