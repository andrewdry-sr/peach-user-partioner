FROM 000355291881.dkr.ecr.eu-west-1.amazonaws.com/dockerhub/library/python:3.11

WORKDIR /app

COPY src/indexer .
RUN pip3 install -r requirements.txt

ENTRYPOINT ["python", "-u", "main.py"] 

