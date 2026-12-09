import argparse
import json
import time

import paho.mqtt.client as mqtt

from config import NUM_LUGARES, BROKER, PORTA


def argumentos():
    parser = argparse.ArgumentParser(description="Teste de carga MQTT do estacionamento.")
    parser.add_argument("--mensagens", type=int, default=1000)
    parser.add_argument(
        "--intervalo-ms",
        type=float,
        default=1.0,
        help="Intervalo entre mensagens, em milissegundos (ex.: 10 ou 1)."
    )
    return parser.parse_args()


args = argumentos()
if args.mensagens <= 0 or args.intervalo_ms < 0:
    raise SystemExit("Indica um número de mensagens positivo e um intervalo não negativo.")

cliente = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2)
cliente.connect(BROKER, PORTA)
cliente.loop_start()

intervalo_segundos = args.intervalo_ms / 1000

print("\n--- TESTE DE CARGA MQTT ---")
print(f"Lugares configurados: {NUM_LUGARES}")
print(f"Mensagens: {args.mensagens}")
print(f"Intervalo pretendido: {args.intervalo_ms} ms")

inicio = time.perf_counter()
mensagens_publicadas = []
falhas_envio = 0

for sequencia in range(1, args.mensagens + 1):
    numero_lugar = ((sequencia - 1) % NUM_LUGARES) + 1
    sensor_id = f"Lugar_{numero_lugar}"
    estado = "ocupado" if sequencia % 2 == 0 else "livre"

    mensagem = {
        "sensor_id": sensor_id,
        "estado": estado,
        "sequencia": sequencia,
        "timestamp_envio": time.perf_counter_ns()
    }

    resultado = cliente.publish(
        f"estacionamento/sdtr2026/{sensor_id}",
        json.dumps(mensagem),
        qos=0
    )

    if resultado.rc == mqtt.MQTT_ERR_SUCCESS:
        mensagens_publicadas.append(resultado)
    else:
        falhas_envio += 1
        print(f"Falha ao colocar a mensagem {sequencia} na fila MQTT.")

    if sequencia % 100 == 0:
        print(f"Enviadas: {sequencia}/{args.mensagens}")

    if intervalo_segundos:
        time.sleep(intervalo_segundos)

# Dar tempo para o cliente MQTT terminar de enviar as mensagens.
cliente.disconnect()

duracao = time.perf_counter() - inicio
print("\n--- TESTE CONCLUÍDO ---")
print(f"Mensagens submetidas: {args.mensagens}")
print(f"Duração do envio: {duracao:.3f} s")
print(f"Taxa aproximada: {args.mensagens / duracao:.2f} mensagens/s")
print("Executa 'python analise.py' para analisar as latências recebidas pelo servidor.")