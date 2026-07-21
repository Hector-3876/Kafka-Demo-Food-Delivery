from confluent_kafka import Consumer
import json

#el group id es un string único que identifica al grupo consumidor. 
#este consumidor pertenece a x grupo, así cuando tienes varios se dividen la carga y procesan en paralelo

#auto offset reset, le dice a nuesrro consumer si no puede encontrar en donde se quedó leyendo mensajes
#por ejemplo ahorita mandamos ya 2 mensajes, aun no creabamos este consumer entonces al inciar no va a tener idea de donde se quedó entonces empezará desde el principio
# si no supiste en dónde te quedaste empieza desde el principio

consumer_config = {
    'bootstrap.servers':'localhost:9092',
    "group.id": "order-tracker",
    "auto.offset.reset": "earliest"
}
consumer = Consumer(consumer_config)

#es una lista pq podría suscribirse a muchos tópicos
consumer.subscribe(["orders"])

print("Consumer is runnning and subscribed to orders topic")


#ahora vamos a poner un try
# es importante cerrar correctamente la conexión con kafka
#imaginate que falla el consumer a medio poll, así se pierden msg del broker


# ahora vamos a hacer un loop infinito que revise siempre si hay un nuevo mensaje en el tópico
try: 
    while True:
        #poll es pedirle al broker nuevos mensajes del tópico y los regresa en este caso a msg

        msg = consumer.poll(1.0)
        
        if msg is None:
            continue
        if msg.error():
            print("Error: ", msg.error())
            continue
        
        #lo desciframos de bytes a str
        value = msg.value().decode("utf-8")
        
        #ahora queremos de str a json
        order = json.loads(value)
        
        #como ya sabemos los valores del json que hizo el producer, podemos sacarlos porque es un dictionary
        print(f"Received order: {order['quantity']} x {order['item']} from {order['user']}")

#ponemos si hay alguna excepción como interrumpido con ctrl + c
except KeyboardInterrupt:
    print("\n Stopping Consumer")

finally: 
    #si hay otro error o por el estilo siempre queremos hacer el .close()
    consumer.close()