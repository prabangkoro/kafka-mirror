# Description
This spring boot app copy kafka message from source topic and publish to target topic.
This app also listen to both topic and produces log on console or file.

# Requirement
Run kafka on port 19092 and 29092 by docker-compose
```shell
docker-compose up
```

# Run Application
```shell
./gradlew bootRun
```

