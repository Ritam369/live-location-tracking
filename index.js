import http from "node:http";
import path from "node:path";

import express from "express";
import { Server } from "socket.io";

import { kafkaClient } from "./kafka-client.js";
import { group } from "node:console";

async function main() {
  const PORT = process.env.PORT || 3000;

  const app = express();
  const server = http.createServer(app);
  const io = new Server(server);

  const kafkaProducer = kafkaClient.producer();
  await kafkaProducer.connect();

  const kafkaConsumer = kafkaClient.consumer({
    groupId: `socket-server-${PORT}`,
  });
  await kafkaConsumer.connect();

  await kafkaConsumer.subscribe({
    topics: ['location-updates'],
    fromBeginning: true,
  });

  kafkaConsumer.run({
    eachMessage: async ({ topic, partition, message, heartbeat }) => {
      //whenever there will be any message, this callback will run
      const data = JSON.parse(message.value.toString()); //.toString() korte holo karon binary format e ase message
      console.log(`kafkaConsumer data received:`, { data });
      await heartbeat(); //by this consumer sends acknowledge to Kafka, that it's alive to subscribe the messages, if for any event the heartbeat gets missed, then kafka will declare that consumer as dead
      io.emit('server:location:update', {
        id: data.id,
        latitude: data.latitude,
        longitude: data.longitude
      });
    },
  });

  app.use(express.static(path.resolve("./public")));

  io.on("connection", (socket) => {
    console.log("a new socket connected" + socket.id);

    socket.on("client:location:update", async (location) => {
      console.log(
        `Received location update for ${socket.id}: ${JSON.stringify(location)}`,
      );

      //frontend theke location elo then producer side theke Kafka r system e pathiye deoa holo
      await kafkaProducer.send({
        topic: "location-updates",
        messages: [
          {
            key: socket.id, //particular socket.id er basis e jaate location updates jaay; jaar kache jaoar kotha taar kachei jno jaay (unique identifier for consumer) (this is deciding the partition)
            //NOTE: key dile partition deoar dorkar pore nah as key dile kafka nije thekei ekta hashed function chaliye partition thik kore neyy, abar partition dile key deoar dorkar nei
            value: JSON.stringify({
              id: socket.id,
              latitude: location.latitude,
              longitude: location.longitude,
            }),
          },
        ],
      });
    });

    socket.on("disconnect", () => {
      console.log(`user disconnected: ${socket.id}`);
    });
  });

  app.get("/health", (req, res) => {
    res.json({ healthy: "true" });
  });

  server.listen(PORT, () => {
    console.log(`Server is running on http://localhost:${PORT}`);
  });
}

main();
