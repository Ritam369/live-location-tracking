import {kafkaClient} from './kafka-client.js'

async function setup(){
    const kafkaAdmin = kafkaClient.admin();

    console.log("Connecting to Kafka admin...");
    await kafkaAdmin.connect();
    console.log("Kafka admin connected.");

    await kafkaAdmin.createTopics({
        topics : [{
            topic: "location-updates",
            numPartitions: 2
        }]
    })

    await kafkaAdmin.disconnect();
}

setup()