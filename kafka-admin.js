import {kafkaClient} from './kafka-client.js'

//this is just a setup script for setting up topics and partitions, run once only
async function setup(){
    const kafkaAdmin = kafkaClient.admin();

    console.log("Connecting to Kafka admin...");
    await kafkaAdmin.connect();
    console.log("Kafka admin connected.");

    await kafkaAdmin.createTopics({
        topics : [{
            topic: 'location-updates',
            numPartitions: 2
        }]
    })

    await kafkaAdmin.disconnect();
}

setup()