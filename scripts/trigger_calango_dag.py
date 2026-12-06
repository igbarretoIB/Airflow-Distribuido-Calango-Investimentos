"""Dispara uma ou várias execuções de uma DAG no Airflow local."""

from __future__ import annotations

import argparse
import json
import subprocess
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env", override=False)


def trigger_dag_run(
    dag_id: str,
    run_id: str,
    container: str,
) -> tuple[str, str]:
    """Cria uma execução da DAG usando a CLI dentro do webserver."""
    command = [
        "docker",
        "exec",
        container,
        "airflow",
        "dags",
        "trigger",
        "--run-id",
        run_id,
        "--conf",
        json.dumps({"triggered_by": "calango_project_script"}),
        dag_id,
    ]

    result = subprocess.run(
        command,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )

    if result.returncode != 0:
        detail = result.stderr.strip() or result.stdout.strip()
        raise RuntimeError(
            f"Falha ao disparar {dag_id} ({run_id}): {detail}"
        )

    return run_id, result.stdout.strip()


def main() -> int:
    """Valida argumentos e dispara as execuções solicitadas."""
    parser = argparse.ArgumentParser(
        description=(
            "Dispara DAGs pelo container airflow-webserver. "
            "Use --runs 5 para simular cinco execuções concorrentes."
        )
    )
    parser.add_argument(
        "--dag-id",
        default="calango_autoscaling_simulation",
        help="Identificador da DAG cadastrada no Airflow.",
    )
    parser.add_argument(
        "--runs",
        type=int,
        default=5,
        help="Quantidade de execuções a disparar (padrão: 5).",
    )
    parser.add_argument(
        "--container",
        default="airflow-webserver",
        help="Container que executará a CLI do Airflow.",
    )
    parser.add_argument(
        "--prefix",
        default="calango_simulacao",
        help="Prefixo usado para identificar os run_id.",
    )
    args = parser.parse_args()

    if args.runs < 1 or args.runs > 20:
        parser.error("--runs precisa estar entre 1 e 20.")

    timestamp = datetime.now().strftime("%Y%m%dT%H%M%S%f")
    run_ids = [
        f"manual__{args.prefix}__{timestamp}__{index:02d}"
        for index in range(1, args.runs + 1)
    ]

    print(f"DAG: {args.dag_id}")
    print(f"Execuções solicitadas: {args.runs}")
    print("Disparando execuções em paralelo...")

    failures = 0
    with ThreadPoolExecutor(max_workers=args.runs) as executor:
        futures = {
            executor.submit(
                trigger_dag_run,
                args.dag_id,
                run_id,
                args.container,
            ): run_id
            for run_id in run_ids
        }

        for future in as_completed(futures):
            run_id = futures[future]
            try:
                _, output = future.result()
                print(f"[OK] {run_id}")
                if output:
                    print(output)
            except Exception as error:
                failures += 1
                print(f"[ERRO] {run_id}: {error}")

    print(
        f"Resultado: {args.runs - failures}/{args.runs} "
        "execuções disparadas com sucesso."
    )
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
