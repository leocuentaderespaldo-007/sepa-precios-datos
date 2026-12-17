name: Actualizar Precios SEPA

on:
  schedule:
    # Revisa cada 2 horas entre las 07:00 y las 17:00 hora Argentina (10:00 a 20:00 UTC)
    - cron: '0 10,12,14,16,18,20 * * *'
  workflow_dispatch:

permissions:
  contents: write

jobs:
  procesar:
    runs-on: ubuntu-latest
    steps:
      - name: Clonar repositorio
        uses: actions/checkout@v4

      - name: Configurar Python
        uses: actions/setup-python@v5
        with:
          python-version: '3.11'

      - name: Instalar dependencias (DuckDB y Requests)
        run: pip install -r requirements.txt

      - name: Ejecutar script SEPA
        run: python procesar_sepa.py

      - name: Guardar archivos JSON en GitHub
        run: |
          git config --local user.email "github-actions[bot]@https://github.com"
          git config --local user.name "github-actions[bot]"
          git add data/
          git diff --quiet && git diff --staged --quiet || (git commit -m "Actualización automática SEPA" && git push)
