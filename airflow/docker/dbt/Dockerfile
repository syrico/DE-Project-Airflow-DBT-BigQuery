FROM python:3.11-slim

# set working directory
WORKDIR /app

# copy requirements.txt
COPY requirements.txt .

# install dependencies
RUN pip install --no-cache-dir -r requirements.txt

# (opsional) copy script ke image
COPY . .

# default command, bisa diganti di docker-compose
CMD ["python3"]
