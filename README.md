# Impresora POS

Cliente local para registrar la impresora POS58/POS80 y recibir trabajos del
servidor mediante polling. Envía ESC/POS directamente por USB.

## Configuración

1. Conecta y enciende la impresora POS.
2. Ejecuta `cargo run`.
3. Revisa el servidor (`https://bar.casualred.com/api/printers`), nombre (`Caja 1`), papel (`58` o `80`), intervalo de
   consulta y dispositivo USB detectado.
4. Ingresa el token Bearer nuevo y pulsa **Guardar token seguro**. El token se
   guarda en el llavero de macOS, no en `settings.json`.
5. Pulsa **Registrar impresora (1 vez)**. La respuesta `data.id` se guarda como
   `PRINTER_ID` en la configuración local. No vuelvas a registrarla si ya hay
   un ID.
6. Para usar otra impresora, pulsa **Nueva impresora**, cambia su nombre y
   selecciónala en el menú **Impresora**. Puedes volver a cambiar el nombre de
   cada impresora y conservar su propio `PRINTER_ID`, papel y dispositivo USB.

La configuración local se guarda en
`~/Library/Application Support/Impresora POS/settings.json`. El intervalo
inicial es 5 segundos y se puede ajustar entre 1 y 300.

## Protocolo

- Registro: `POST /api/printers` con `{ "nombre": "...", "papel": "58|80" }`.
- Polling: `GET /api/printers/{PRINTER_ID}/jobs/next`.
- Sin trabajo: `{ "data": null }`.
- Trabajo: la app lee `data.id`, `data.printer_id` y `data.ticket`, imprime y
  luego envía `POST /api/print-jobs/{id}/ack`.
- Si el ticket o la impresión falla, envía `POST /api/print-jobs/{id}/fail`
  con `{ "error": "motivo" }` para que el servidor lo reencole.

Se asume que `ticket` usa `ticketNumber`, `currency`, `items` (`name`,
`quantity`, `unitPrice`) y `total`. `baud_rate` no se usa en USB clase impresora.
Si el ACK falla después de imprimir, el estado lo avisa: el servidor podría
reentregar el trabajo.
