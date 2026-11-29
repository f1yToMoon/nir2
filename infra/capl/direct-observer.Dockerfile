ARG CAPL_IMAGE=nir/capl:dev
FROM ${CAPL_IMAGE}

RUN apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends tshark \
 && apt-get clean

CMD ["python", "-m", "capl.advisor.direct_observer"]
