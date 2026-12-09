import csv
import math
import statistics

ficheiro_csv = "resultados_latencia.csv"
latencias = []

with open(ficheiro_csv, "r", newline="", encoding="utf-8") as ficheiro:
    leitor = csv.DictReader(ficheiro)
    for linha in leitor:
        try:
            latencias.append(float(linha["latencia_ms"]))
        except (ValueError, KeyError, TypeError):
            continue

if not latencias:
    print("Não existem medições no CSV.")
else:
    ordenadas = sorted(latencias)
    indice_p99 = max(0, math.ceil(0.99 * len(ordenadas)) - 1)
    p99 = ordenadas[indice_p99]

    diferencas = [
        abs(latencias[i] - latencias[i - 1])
        for i in range(1, len(latencias))
    ]
    jitter = statistics.mean(diferencas) if diferencas else 0.0

    print("\n--- ANÁLISE DAS LATÊNCIAS ---")
    print(f"Mensagens analisadas: {len(latencias)}")
    print(f"Latência mínima: {min(latencias):.3f} ms")
    print(f"Latência média: {statistics.mean(latencias):.3f} ms")
    print(f"Latência máxima: {max(latencias):.3f} ms")
    print(f"P99: {p99:.3f} ms")
    print(f"Jitter médio (diferença absoluta entre amostras consecutivas): {jitter:.3f} ms")

    