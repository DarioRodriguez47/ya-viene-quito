# Cómo contribuir

## Antes de escribir código

- `contracts/` es lo único que comparten back end y front end. El código sigue a los contratos, no al revés.
- Lee `docs/architecture.md` y los registros de `docs/adr/`.

## Preparación

Necesitas [uv](https://docs.astral.sh/uv/), Node 22, pnpm y Docker.

```sh
cd backend && uv sync && cd ..
cd frontend && pnpm install --frozen-lockfile && cd ..
```

## Comprobaciones

Ejecútalas desde la raíz del repositorio. La CI ejecuta las mismas.

```sh
node scripts/checks.mjs lint         # ruff, import-linter, eslint
node scripts/checks.mjs types        # mypy, tsc
node scripts/checks.mjs unit         # pruebas rápidas
node scripts/checks.mjs integration  # pruebas contra contenedores reales de Redis y PostgreSQL
```

## Estructura del back end

- `backend/libs/platform`: lo que comparten todos los servicios.
- `backend/services/<name>`: distribución `yaviene-<name>`, paquete `src/<name>`, pruebas en `tests/`.
  El workspace lo detecta automáticamente, e import-linter comprueba sus capas siempre que figure en
  `backend/pyproject.toml`.
- Las pruebas que necesitan contenedores llevan `@pytest.mark.integration`. Los fixtures
  `redis_client`, `redis_url` y `postgres_dsn` están disponibles en todas partes.

## Commits y pull requests

Un commit por cambio, en modo imperativo y en inglés. Un pull request explica qué cambia e
incluye el resultado de las comprobaciones.

## Convenciones de los servicios

- `python -m <service>` lo arranca. Los servicios HTTP escuchan en el puerto 8000 y exponen `/health`; el edge quita `/api/<service>`.
- La configuración viene de variables de entorno: `REDIS_URL`, `DATABASE_URL`, `NETWORK_URL`, `INGESTION_URL`, `DEVICE_KEY`, `FAULTS_ENABLED`, más las propias de cada servicio.
- El identificador de dueño de un worker es `<hostname>-<random>`, así dos réplicas nunca chocan.
- Los procesos son crash-only: ante un error irrecuperable salen y el contenedor los reinicia.
