import csv
import json
import sys
import threading
import time
import uuid
from pathlib import Path

import paho.mqtt.client as mqtt

# Permite importar config.py ao executar este ficheiro diretamente.
sys.path.append(str(Path(__file__).resolve().parent.parent))
from config import NUM_LUGARES, BROKER, PORTA

TIMEOUT = 0.5
MAX_TENTATIVAS = 3
INTERVALO_VERIFICACAO = 3
TOPICO_ESTADOS = "estacionamento/sdtr2026/+"
TOPICO_RESPOSTAS = "estacionamento/sdtr2026/+/resposta"

lugares = {f"Lugar_{i}": "desconhecido" for i in range(1, NUM_LUGARES + 1)}
latencias = []
ficheiro_csv = "resultados_latencia.csv"

# Cada pedido tem um identificador. Assim, uma resposta atrasada não deve
# ser confundida com a resposta a um pedido mais recente.
eventos_resposta = {sensor_id: threading.Event() for sensor_id in lugares}
pedidos_ativos = {sensor_id: None for sensor_id in lugares}
lock_pedidos = threading.Lock()

with open(ficheiro_csv, "w", newline="", encoding="utf-8") as ficheiro:
    escritor = csv.writer(ficheiro)
    escritor.writerow(["sequencia", "sensor", "estado", "latencia_ms", "tipo"])

def ao_receber_mensagem(cliente, dados, mensagem):
    instante_rececao = time.perf_counter_ns()

    try:
        conteudo = json.loads(mensagem.payload.decode("utf-8"))

        sensor_id = conteudo["sensor_id"]
        estado = conteudo["estado"]
        sequencia = conteudo["sequencia"]
        instante_envio = conteudo["timestamp_envio"]

        if sensor_id not in lugares:
            print(f"\n[AVISO] Sensor não configurado: {sensor_id}")
            return

        tipo = "resposta" if mensagem.topic.endswith("/resposta") else "atualizacao"

        # PARTE ESSENCIAL: reconhecer a resposta ao pedido do servidor
        if tipo == "resposta":
            request_id = conteudo.get("request_id")

            with lock_pedidos:
                if request_id is not None and request_id == pedidos_ativos[sensor_id]:
                    eventos_resposta[sensor_id].set()

        latencia_ms = (instante_rececao - instante_envio) / 1_000_000

        lugares[sensor_id] = estado
        latencias.append(latencia_ms)

        # Guardar os dados no CSV
        with open(ficheiro_csv, "a", newline="", encoding="utf-8") as ficheiro:
            escritor = csv.writer(ficheiro)
            escritor.writerow([
                sequencia,
                sensor_id,
                estado,
                f"{latencia_ms:.6f}",
                tipo
            ])

        livres = sum(valor == "livre" for valor in lugares.values())
        ocupados = sum(valor == "ocupado" for valor in lugares.values())
        indisponiveis = sum(valor == "indisponivel" for valor in lugares.values())

        print("\n" + "-" * 45)
        print("       ESTADO DO ESTACIONAMENTO")
        print("-" * 45)
        print(f"  Tipo de mensagem: {tipo.upper()}")
        print(f"  Sensor:           {sensor_id}")
        print(f"  Estado:           {estado.upper()}")
        print(f"  Latência:         {latencia_ms:.3f} ms")
        print("-" * 45)
        print(f"  Lugares livres:       {livres}")
        print(f"  Lugares ocupados:     {ocupados}")
        print(f"  Indisponíveis:        {indisponiveis}")
        print("-" * 45)

    except (KeyError, ValueError, json.JSONDecodeError, UnicodeDecodeError) as erro:
        print(f"\n[ERRO] Não foi possível processar a mensagem: {erro}")


def pedir_nova_leitura(sensor_id):
    """Pede o estado a um sensor e faz novas tentativas se não responder."""
    topico = f"estacionamento/sdtr2026/{sensor_id}/pedido"

    for tentativa in range(1, MAX_TENTATIVAS + 1):
        request_id = str(uuid.uuid4())
        evento = eventos_resposta[sensor_id]
        evento.clear()

        with lock_pedidos:
            pedidos_ativos[sensor_id] = request_id

        pedido = {
            "sensor_id": sensor_id,
            "tipo": "pedido_leitura",
            "request_id": request_id
        }
        cliente.publish(topico, json.dumps(pedido), qos=0)
        print(f"Pedido a {sensor_id}: tentativa {tentativa}/{MAX_TENTATIVAS}")

        if evento.wait(TIMEOUT):
            with lock_pedidos:
                pedidos_ativos[sensor_id] = None
            return True

    with lock_pedidos:
        pedidos_ativos[sensor_id] = None

    lugares[sensor_id] = "indisponivel"
    print(f"{sensor_id} não respondeu e foi marcado como indisponível.")
    return False


def verificar_indisponiveis():
    """Confirma periodicamente que todos os sensores continuam ativos."""
    while True:
        time.sleep(INTERVALO_VERIFICACAO)
        for sensor_id in list(lugares):
            pedir_nova_leitura(sensor_id)


cliente = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2)
cliente.on_message = ao_receber_mensagem
cliente.connect(BROKER, PORTA)
cliente.subscribe(TOPICO_ESTADOS, qos=0)
cliente.subscribe(TOPICO_RESPOSTAS, qos=0)
cliente.loop_start()

print("Servidor iniciado.")
print(f"Lugares configurados: {NUM_LUGARES}")
print("A pedir o estado inicial a todos os sensores...")

threading.Thread(target=verificar_indisponiveis, daemon=True).start()

for sensor_id in lugares:
    pedir_nova_leitura(sensor_id)

try:
    while True:
        time.sleep(1)

except KeyboardInterrupt:
    pass
finally:
    cliente.loop_stop()
    cliente.disconnect()




    