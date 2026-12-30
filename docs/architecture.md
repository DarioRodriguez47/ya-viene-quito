# Arquitectura

Ya viene le dice a un pasajero cuándo llega el próximo bus a su parada, con un rango en lugar de un minuto falsamente exacto. Las posiciones de los buses son simuladas.

Por qué está construido así, con sus costos y modos de fallo: [caso de estudio](case-study.md). Cifras
medidas: [resultados](results.md). Qué haría falta en producción: [producción](production.md).

![Servicios, canales de eventos y base de datos](diagrams/architecture.es.png)

Compose ejecuta el simulador junto a `ingestion`, así que se salta el proxy; un dispositivo real
pasaría por él. El perfil `observability` añade un contenedor con el colector, Tempo, Prometheus y
Grafana. Nada depende de él.

## Servicios

| Servicio | De qué es dueño | Por qué está separado |
|---|---|---|
| network | líneas, recorridos, paradas (PostGIS, esquema `network`) | Cambia poco; todos los demás lo leen |
| ingestion | nada | Debe seguir en pie y rápido aunque el procesamiento esté caído |
| tracking | última posición de cada vehículo (esquema `tracking`) | CPU por evento; escala por partición |
| arrivals | velocidades por tramo, predicciones, llegadas observadas (esquema `arrivals`) | El modelo cambia a su propio ritmo |
| live | vista en memoria, sockets abiertos | Mantiene los sockets; su carga crece con los espectadores y con los buses |
| simulator | flota virtual | Hace las veces de los dispositivos GPS reales |

Un servicio nunca lee el esquema de otro. Cada uno tiene su propio rol en la base de datos.

## Cómo viaja un evento

![Proceso en notación BPMN, con un carril por participante](diagrams/process.es.png)

Los dos diagramas se editan con [draw.io](https://app.diagrams.net): cambia el archivo `.drawio` en
[diagrams](diagrams) y expórtalo al PNG del mismo nombre al 150 %.

- **Orden.** El vehículo decide la partición, 8 por canal. Cada worker de `tracking` mantiene un
  permiso (lease) de 5 s por partición, así que a un vehículo lo atiende un solo worker a la vez
  ([ADR 2](adr/0002-partition-leases.md)).
- **Sin pérdidas, pero con repetidos.** Los consumidores publican, guardan y solo entonces confirman
  ([ADR 3](adr/0003-publish-before-persist.md)). Todo consumidor ignora lo que no es más nuevo.
- **Eventos erróneos.** El que no cumple su contrato va a `<channel>.dead`; un operador lo lista y lo
  reenvía con `python -m yaviene_platform.dead_letters`. `live` solo lo omite. Un evento válido que
  hace fallar el código se reintenta y detiene su partición.
- **Demasiada entrada.** `ingestion` responde 503 con `Retry-After` cuando `tracking` tiene más de
  10 000 posiciones esperando. No vigila `arrivals`.
- **Retención.** Los streams conservan unas 20 000 entradas por partición. Un consumidor más
  atrasado que eso pierde las más viejas sin aviso.
- **Vista en vivo.** `live` no tiene base de datos: al arrancar relee los últimos 90 s. Valida cada
  evento, convierte sus datos a JSON una vez y envía ese mismo texto a todos los clientes. Un cliente
  que se atrasa más de 100 mensajes se desconecta y recibe un estado completo al volver.
- **Traza.** El sobre lleva `traceparent`, así que una sola traza sigue una posición entre servicios.

## Qué limita cada parte

| Parte | Hoy | Para crecer |
|---|---|---|
| ingestion | Una réplica, sin estado | Añadir réplicas |
| tracking | Dos réplicas | Hasta 8, una por partición |
| arrivals | Una instancia ([ADR 5](adr/0005-single-arrivals-instance.md)) | Reparticionar `vehicles.moved` por línea |
| live | Un proceso lee todos los eventos | Las réplicas se reparten los espectadores, no los eventos; repartir estos requiere dividir por línea |
| Redis, PostgreSQL, edge | Una instancia de cada uno | Aceptado en local; ver [producción](production.md) |

## Capas dentro de un servicio Python

```
backend/services/<name>/src/<name>/
  domain/          reglas puras y objetos de valor; sin E/S ni imports del framework
  application/     una clase por caso de uso; depende de puertos Protocol que declara en ports.py
  infrastructure/  adaptadores: Redis, PostgreSQL, HTTP
  entrypoints/     routers de FastAPI o manejadores de streams; traducen y delegan
  settings.py      pydantic-settings
  main.py          raíz de composición; el único lugar que construye adaptadores
```

Las dependencias apuntan hacia dentro. `import-linter` lo exige en CI.

## Reglas de código

- Cláusulas de guarda y retornos tempranos. Sin condicionales anidados. La variación va en un mapa o en un objeto polimórfico, no en una cadena de if/elif.
- Dataclasses congeladas para los valores del dominio; pydantic solo en los bordes.
- La hora viene de un `Clock` inyectado. Las pruebas nunca esperan tiempo real.
- Los errores son excepciones con nombre, traducidas a problem+json en un solo lugar.
- Las funciones hacen una sola cosa. Los comentarios explican por qué, nunca qué.
- Ninguna clase base ni opción sin un segundo usuario real.

## Front end

`frontend/` habla con el back end solo a través de `/contracts`: REST y WebSocket detrás del proxy de entrada. Nunca ve Redis ni PostgreSQL. El código se agrupa por funcionalidad (`features/line`, `features/arrivals`, `features/operations`), porque las capas hexagonales ahí solo añadirían archivos.

## Repositorio

```
contracts/           esquemas de eventos, OpenAPI, AsyncAPI, mensajes WebSocket; lo único que comparten ambos lados
backend/libs/platform/   bus de eventos, permisos de partición, eventos apartados, migraciones, telemetría, errores HTTP, modelos de contrato
backend/services/    una carpeta por microservicio
frontend/packages/client/   cliente TypeScript compartido por web y móvil
frontend/apps/       web, mobile
data/                líneas y fondo del mapa, construidos a partir de OpenStreetMap
infra/               Caddy, roles de Postgres, tablero de Grafana
load/                prueba de carga k6 y prueba de caída
scripts/             comprobaciones, compatibilidad de contratos, verificación de traza
```
