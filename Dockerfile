FROM docker.io/library/node:22-alpine

WORKDIR /app

COPY *.js ./

USER node