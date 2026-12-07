# Comparación puntual con SwimRecords

`swimrecords_delta.py` compara **una** fila de Suite con la página pública de
esa prueba de SwimRecords. No hace un recorrido masivo, no borra ni escribe
registros y no envía credenciales a SwimRecords. Solo admite récords argentinos
absolutos individuales de mujeres o varones en piscina larga o corta. Se debe
seleccionar explícitamente el ID; el script no tiene programación automática.

```sh
# SUPABASE_URL y SUPABASE_SERVICE_ROLE_KEY deben corresponder al proyecto Suite.
python swimrecords_delta.py --record-id 240
```

También puede recibir por `--stdin-record` una lista JSON de una única fila
obtenida mediante una consulta de lectura de Suite. Este modo no verifica por
sí solo que la fila ingresada provenga de Suite. Un formato inesperado o una
prueba, categoría o género incompatibles detienen la comparación.

La respuesta incluye la diferencia en milisegundos (fuente menos Suite),
identidad del atleta, fecha de la marca y URL. SwimRecords es independiente,
la fecha de actualización de su resumen no se verifica y puede no coincidir con
la tabla dinámica. La fecha de la marca no demuestra homologación ni vigencia;
las diferencias requieren revisión antes de modificar registros. Consultar los
[términos de SwimRecords](https://swimrecords.com.ar/terminos-y-condiciones),
incluidas sus condiciones para otros usos y para consultas automáticas.

El 6 de diciembre de 2026 la comparación puntual del ID 240 informó 8:09.20
en Suite y 8:22.01 para Hein en la página pública. La fila existente figura
como verificada, pero no tiene fecha ni fuente; esta diferencia por sí sola no
permite decidir automáticamente cuál sustituir.
