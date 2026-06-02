FROM amazon/aws-cli

WORKDIR /app

RUN yum update && yum install -y jq gzip
RUN mkdir -p /tmp/dest

COPY ./src/partitioner.sh /app/
ENTRYPOINT ["bash", "partitioner.sh"]