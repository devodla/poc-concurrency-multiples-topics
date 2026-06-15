import json
import time
import random
import sys
from concurrent.futures import ThreadPoolExecutor

# Intentar importar la librería nativa de Kafka incluida en la imagen de Confluent
try:
    from kafka import KafkaProducer
except ImportError:
    print("Instalando dependencia necesaria 'kafka-python'...")
    import subprocess
    subprocess.check_call([sys.executable, "-m", "pip", "install", "kafka-python"])
    from kafka import KafkaProducer

BOOTSTRAP_SERVERS = 'localhost:9092'
TOPICS = ['topic-a', 'topic-b', 'topic-c']

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def enviar_mensaje(args):
    topico, payload = args
    # Simular una ligera latencia de red aleatoria de milisegundos para forzar el desorden
    time.sleep(random.uniform(0.01, 0.05))
    producer.send(topico, payload)

def ejecutar_rafaga(cantidad_mensajes, order_id_base, id_inicial):
    print(f"\\n>>> Iniciando ráfaga de {cantidad_mensajes} mensajes de forma concurrente...")
    
    # Creamos un lote de mensajes con timestamps incrementales (Orden Real)
    lote_mensajes = []
    base_timestamp = int(time.time() * 1000)
    
    for i in range(cantidad_mensajes):
        id_actual = id_inicial + i
        payload = {
            "orderId": f"{order_id_base}",
            "topicSource": "desconocido", # Se pisa dinámicamente
            "eventTimestamp": base_timestamp + (id_actual * 10), # Secuencia cronológica lógica
            "data": f"Sub-item de auditoria numero {id_actual}"
        }
        lote_mensajes.append(payload)
    
    # IMPORTANTE: Desordenamos el lote completamente antes de enviarlo a Kafka
    random.shuffle(lote_mensajes)
    
    # Asignamos tópicos aleatorios a cada mensaje simulando los diferentes sistemas de origen
    tareas = []
    for msg in lote_mensajes:
        topico_elegido = random.choice(TOPICS)
        msg["topicSource"] = topico_elegido
        tareas.append((topico_elegido, msg))
    
    # Enviar concurrentemente usando un pool de hilos
    with ThreadPoolExecutor(max_workers=20) as executor:
        executor.map(enviar_mensaje, tareas)
        
    producer.flush()
    print(f"¡Lote de {cantidad_mensajes} mensajes enviado exitosamente a Kafka!")

if __name__ == "__main__":
    ORDER_ID_TEST = "PEDIDO-STRESS-999"
    
    print("=========================================================")
    print(f"  INICIANDO TEST DE ESTRÉS PARA ORDEN: {ORDER_ID_TEST}  ")
    print("=========================================================")
    
    # ESCENARIO parte 1: 75 mensajes distribuidos en una ventana de 2 segundos
    start_time = time.time()
    ejecutar_rafaga(cantidad_mensajes=75, order_id_base=ORDER_ID_TEST, id_inicial=1)
    
    elapsed = time.time() - start_time
    time_to_wait = max(0, 2.0 - elapsed)
    if time_to_wait > 0:
        print(f"Esperando {time_to_wait:.2f} segundos para cumplir la ventana de 2s...")
        time.sleep(time_to_wait)
        
    # ESCENARIO parte 2: Otros 15 mensajes posteriormente
    print("\\n--- VENTANA DE 2 SEGUNDOS CUMPLIDA ---")
    print("Enviando ráfaga tardía de 15 mensajes complementarios...")
    ejecutar_rafaga(cantidad_mensajes=15, order_id_base=ORDER_ID_TEST, id_inicial=76)
    
    print("\\n=========================================================")
    print("  Script finalizado. Monitorea los logs de tu App en ECS ")
    print("=========================================================")