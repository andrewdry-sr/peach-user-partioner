FROM 000355291881.dkr.ecr.eu-west-1.amazonaws.com/dockerhub/library/python:3.11

WORKDIR /app


COPY requirements.txt requirements.txt
RUN pip3 install -r requirements.txt


COPY ./src/partitioner.py /app/
COPY ./src/file_utils.py /app/
COPY ./src/config.py /app/
COPY ./src/metrics.py /app/
ENTRYPOINT ["python", "-u", "partitioner.py"]

