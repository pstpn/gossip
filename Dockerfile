FROM scratch
COPY gossip-linux /gossip
ENTRYPOINT ["/gossip"]
