FROM 000355291881.dkr.ecr.eu-west-1.amazonaws.com/dockerhub/library/python:3.13

WORKDIR /app


COPY requirements_converter.txt requirements.txt
RUN pip3 install -r requirements.txt


COPY ./src/parquet_converter.py /app/
COPY ./src/config.py /app/
ENTRYPOINT ["python", "-u", "parquet_converter.py"]

