import {kafkaClient} from "./kafka-client.js"

async function init(){
    const kafkaConsumer = kafkaClient.consumer({
    groupId: `database-processor`,
  });
  await kafkaConsumer.connect();

  await kafkaConsumer.subscribe({
    topics: ['location-updates'],
    fromBeginning: true,
  });

  kafkaConsumer.run({
    eachMessage: async ({ topic, partition, message, heartbeat }) => {
      //whenever there will be any message, this callback will run
      const data = JSON.parse(message.value.toString());
      console.log(`INSERT INTO DB:`, { data });
      await heartbeat();
      
    },
  });
}

init()