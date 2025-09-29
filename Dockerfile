FROM alpine


WORKDIR /
COPY ./manager .
RUN chmod +x ./manager


ENTRYPOINT ["/manager"]
