# d1-sync

## Respaldo condicional de la réplica oficial

Railway solicita la sincronización a las 07:00, 11:00, 15:00, 19:00 y 23:00 (Lima). GitHub Actions programa una comprobación media hora después, en el mismo workflow. Los horarios no cambian; queda pendiente el intervalo nocturno.

El turno se determina con la hora de creación de la ejecución de GitHub en UTC, nunca con la hora a la que obtuvo un runner. Si una ejecución atrasada cae fuera de la ventana reconocida, sincroniza sin deduplicación en vez de omitir a ciegas. Una ejecución del mismo turno puede omitir la copia solo si encuentra un comprobante no expirado del mismo workflow, repositorio, rama y revisión, originado en una corrida anterior exitosa. El comprobante se guarda como artefacto temporal de GitHub (2 días) tras comprobar que terminó el programa de sincronización y emitió un corte aplicado y validado dentro de ese turno. Reutiliza el bloqueo de la sincronización existente; no crea tablas ni cambia credenciales o reglas de escritura. Si la API o la publicación del comprobante falla, el siguiente intento conserva el comportamiento seguro y vuelve a reconciliar. Para una ejecución manual excepcional existe `force_sync`.

`DR_SYNC_SKIPPED` no prueba un nuevo corte: apunta al ID de la ejecución ya validada. Para medir frescura, usar `DR_SYNC_RESULT` con `status=applied` y `source_cut_utc`, no el estado verde ni la hora del intento omitido. El chequeo aproximado del disparador de Railway por ejecuciones exitosas no sustituye ese monitoreo.

Pruebas sin credenciales ni bases reales: `python3 -m unittest -v test_sync_slot`. El job de pruebas del PR no puede ejecutar la sincronización oficial.
