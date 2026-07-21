#en nuestro venv instalamos pip install confluent-kafka

from confluent_kafka import Producer
import uuid
import json

# le damos la ruta de dónde puede acceder a kafka, que es 9092
#el bootstrap es para decirle que en esa dirección descubra todos los brokers del cluster
producer_config = {
    'bootstrap.servers': 'localhost:9092'
}

producer = Producer(producer_config)

#creamos la función para detectar errores y meterlos al log
#como es una función callback, si el err viene vacío signfica que todo bien
def delivery_report(err, msg):
    if err:
        print(f"Delivery Report error {err}")
    else:
        #el mensaje esta en bytes entonces debes extraer
        print(f"Delivered {msg.value().decode('utf-8')}")




#creamos el json que estaremos enviando al tópico de KAFKA
#uuid es para generar numeros random 128 bit. (ids únicos)
order = {
    "order_id": str(uuid.uuid4()),
    "user": "Héctor",
    "item": "mushroom pizza",
    "quantity": 2
}

#ahora debemos convertir este json en un formato compatible con kafka(bytes)

#convertimos el json en un string usando dumps
#encode the string into byte format: example: 0x7b 0x22 etc
value = json.dumps(order).encode("utf-8")

#Definimos el nombre del tópico y en value estamos mandando el mensaje en bytes
#opcional pero recomendado, crearemos la función delivery que se encarga de anotar en el log cualquier error que pueda surgir, para así saber si los mensajes llegan correctamente
producer.produce(
    topic="orders", 
    value=value,
    callback=delivery_report
)

#flush es porque kafka normalmente hace mini batches cuando tiene millones de datos a la vez
# si llega a fallar queremos hacer un flush que se encarga de enviar los mensajes pendientes en el buffer
# asi antes de salirse habrá mandado todos los mensajes que tiene en buffer
#así se asegura que sí lleguen a kafka y que no se pierdan
producer.flush()