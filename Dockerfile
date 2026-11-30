FROM gcr.io/distroless/static:nonroot
ARG TARGETARCH
WORKDIR /
COPY --chmod=755 bin/registry-manage-instance_linux_${TARGETARCH} /registry-manage-instance
ENTRYPOINT ["/registry-manage-instance"]
CMD ["help"]
