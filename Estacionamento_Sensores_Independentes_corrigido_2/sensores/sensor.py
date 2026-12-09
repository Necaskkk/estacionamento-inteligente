import argparse
import json
import time
import sys
from pathlib import Path

import paho.mqtt.client as mqtt

# Permite importar config.py mesmo quando este ficheiro é executado
# diretamente a partir da pasta sensores.
sys.path.append(str(Path(__file__).resolve().parent.parent))
from config import NUM_LUGARES, BROKER, PORTA


def obter_argumentos():
    parser = argparse.ArgumentParser(
        description="Simulador de um sensor de estacionamento independente."
    )
    parser.add_argument(
        "--id",
        type=int,
        required=True,
        help="Número do lugar/sensor (por exemplo, 1 para Lugar_1)."
    )
    return parser.parse_args()


args = obter_argumentos()
if not 1 <= args.id <= NUM_LUGARES:
    raise SystemExit(
        f"ID inválido. Escolhe um número entre 1 e {NUM_LUGARES}."
    )

SENSOR_ID = f"Lugar_{args.id}"
TOPICO_ESTADO = f"estacionamento/sdtr2026/{SENSOR_ID}"
TOPICO_PEDIDO = f"{TOPICO_ESTADO}/pedido"
TOPICO_RESPOSTA = f"{TOPICO_ESTADO}/resposta"

# Cada execução deste ficheiro representa apenas um sensor.
estado_atual = "livre"
sequencia = 0


def publicar_estado(novo_estado):
    """Publica uma alteração de estado apenas quando existe mudança."""
    global estado_atual, sequencia

    if estado_atual == novo_estado:
        print(f"{SENSOR_ID} já está {novo_estado}.")
        return

    estado_atual = novo_estado
    sequencia += 1
    mensagem = {
        "sensor_id": SENSOR_ID,
        "estado": estado_atual,
        "sequencia": sequencia,
        "timestamp_envio": time.perf_counter_ns()
    }
    cliente.publish(TOPICO_ESTADO, json.dumps(mensagem), qos=0)
    print(f"{SENSOR_ID}: {estado_atual}.")


def ao_receber_pedido(cliente, dados, mensagem):
    """Responde ao servidor com o estado conhecido por este sensor."""
    global sequencia

    try:
        pedido = json.loads(mensagem.payload.decode("utf-8"))
        sequencia += 1
        resposta = {
            "sensor_id": SENSOR_ID,
            "estado": estado_atual,
            "sequencia": sequencia,
            "timestamp_envio": time.perf_counter_ns(),
            "request_id": pedido.get("request_id")
        }
        cliente.publish(TOPICO_RESPOSTA, json.dumps(resposta), qos=0)
    except (json.JSONDecodeError, UnicodeDecodeError) as erro:
        print(f"Não consegui interpretar o pedido: {erro}")


cliente = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2)
cliente.on_message = ao_receber_pedido

print(f"A iniciar {SENSOR_ID}...")
cliente.connect(BROKER, PORTA)
cliente.subscribe(TOPICO_PEDIDO, qos=0)
cliente.loop_start()

try:
    while True:
        print(f"\n--- {SENSOR_ID} ---")
        print("1 - Carro estaciona (lugar ocupado)")
        print("2 - Carro sai (lugar livre)")

        try:
            opcao = input("Escolhe uma opção: ").strip()
        except EOFError:
            break

        if opcao == "1":
            publicar_estado("ocupado")
        elif opcao == "2":
            publicar_estado("livre")
        elif opcao == "0":
            break
        else:
            print("Opção inválida. Escolhe 0, 1 ou 2.")
except KeyboardInterrupt:
    pass
finally:
    cliente.loop_stop()
    cliente.disconnect()



    