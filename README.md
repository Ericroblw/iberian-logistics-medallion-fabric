# Informe Ejecutivo: Arquitectura Medallion Polyglot y Analítica Avanzada en Microsoft Fabric

**Empresa:** Iberian Cloud Logistics & E-Commerce S.L.  
**Autor:** Eric Emmanuel Ramírez Duanca  
**Fecha:** 1 de diciembre de 2026  
**Plataforma:** Microsoft Fabric (Trial - Spain Central) | Workspace: `WS_Iberian_Logisticss` | Lakehouse: `iberian_logistics_lh`  
**Tecnologías:** Apache Spark (PySpark, Scala `Dataset[T]`, Spark SQL), Delta Lake (OneLake), Power BI Desktop & Fabric App  

---

## 1. Resumen Ejecutivo y Arquitectura Medallion Polyglot

**Iberian Cloud Logistics & E-Commerce S.L.** recibe diariamente ficheros JSON semiestructurados de clientes y pedidos con graves problemas de calidad de datos (duplicados, identificadores nulos, edades fuera de rango, precios y cantidades negativas, correos sin `@` y pedidos huérfanos sin cliente válido).

Para resolver esta problemática se ha diseñado e implementado un pipeline extremo a extremo en **Microsoft Fabric** siguiendo la **Arquitectura Medallion** sobre **Delta Lake en OneLake**, combinando tres lenguajes según la fortaleza de cada capa:

1. **Landing Zone (`Files/iberian_logistics_polyglot/landing_json`):** Almacenamiento bruto de los ficheros `raw_customers.json` (167 registros) y `raw_orders_shipments.json` (853 registros).
2. **Capa Bronze (PySpark — `%%pyspark`):** Ingesta sin pérdida de datos añadiendo metadatos de auditoría (`_ingestion_timestamp` y `_source_file`), reparticionando en 4 particiones y registrando las tablas Delta `bronze_customers` y `bronze_orders_shipments`.
3. **Capa Silver (Scala `Dataset[T]` — `%%spark`):** Limpieza, normalización y tipado fuerte en la JVM mediante `case class` (`CustomerRaw`, `CustomerSilver`, `OrderRaw`, `OrderSilver`) y reglas serializables (`SilverRules`), deduplicación y validación de integridad referencial mediante `.joinWith` generando `silver_customers` y `silver_orders_shipments`.
4. **Capa Gold (PySpark + Spark SQL — `%%pyspark` / `%%sql`):** Construcción de 3 Datamarts analíticos (`gold_dm_sales_performance`, `gold_dm_logistics_sla` y `gold_dm_customer_360_rfm`) y compactación física mediante `OPTIMIZE ... ZORDER BY`.
5. **Capa de Consumo (Power BI + Fabric App):** Modelado en Power BI Desktop conectado al punto de conexión de análisis SQL de `iberian_logistics_lh`, creación de un dashboard ejecutivo de 3 páginas y publicación unificada mediante una **App de Microsoft Fabric** en `WS_Iberian_Logisticss`.

![Estructura Medallion en Lakehouse iberian_logistics_lh](./images/03_lakehouse_medallion.png)

---

## 2. Evidencia de Paralelismo y Ejecución Distribuida en Spark (Evidencia 1)

En la verificación del entorno Spark gestionado de Microsoft Fabric (`PASO 0.2`), el clúster devolvió los siguientes parámetros de configuración:

* **Aplicación Spark:** `Caso_Practico_Medallion_Polyglot_Fabric_WS_Iberian_Logisticss_623d60cf-afe0-46e9-8139-1ee7ad5de002`
* **Paralelismo por defecto (`sc.defaultParallelism`):** **8 cores totales en Workers**
* **Particiones Shuffle SQL (`spark.sql.shuffle.partitions`):** **200**

Al paralelizar un RDD de 10.000 elementos en `numSlices=8`, Spark distribuyó exactamente **1.250 registros por partición** (particiones `0` a `7`) sobre los 8 núcleos disponibles del worker `vm-92b42644` (`10.1.192.8`).

![Verificación de paralelismo y reparto de particiones](./images/01_paralelismo_workers.png)

En la pestaña **Executors** de la **Spark UI** se observa el nodo **Driver** (`vm-92b42644:36471`, `29.7 GiB` de memoria asignada) coordinando la sesión junto con la asignación dinámica de Executors de **8 cores y 33.4 GiB de memoria** cada uno (`Executor 1` en `vm-92b42644:34723` con 3.420 tareas completadas y `Executor 2` en `vm-c6b45659:40265` activo con 74 tareas completadas tras la reasignación dinámica del pool).

![Spark UI - Pestaña Executors con Driver y Workers](./images/02_spark_ui_executors.png)

---

## 3. Auditoría de Calidad de Datos: Capa Bronze vs. Capa Silver

### 3.1 Diagnóstico en Capa Bronze (PySpark)

La auditoría ejecutada sobre las tablas brutas reveló un volumen crítico de anomalías que impedían cualquier explotación analítica directa:

| Tabla Bronze | Métrica de Calidad Auditada | Conteo |
| :--- | :--- | :---: |
| `bronze_customers` | Total registros brutos | **167** |
| `bronze_customers` | `customer_id` nulos o vacíos | 5 |
| `bronze_customers` | Edad fuera del rango `[18, 100]` (`-10` y `999`) | 18 |
| `bronze_customers` | Emails inválidos (sin `@`) | 12 |
| `bronze_customers` | Segmentos nulos | 19 |
| `bronze_customers` | Duplicados (sobre `customer_id` no nulo) | 12 |
| `bronze_orders_shipments` | Total registros brutos | **853** |
| `bronze_orders_shipments` | `order_id` nulos o vacíos | 0 |
| `bronze_orders_shipments` | `customer_id` nulos o vacíos | 52 |
| `bronze_orders_shipments` | `quantity <= 0` | 53 |
| `bronze_orders_shipments` | `unit_price <= 0` | 42 |
| `bronze_orders_shipments` | `actual_delivery_days` nulos | 26 |
| `bronze_orders_shipments` | Duplicados (sobre `order_id` no nulo) | 53 |

![Auditoría de calidad en capa Bronze](./images/04_bronze_ingesta_auditoria.png)

### 3.2 Transformación y Saneamiento en Capa Silver (Scala `Dataset[T]`)

Aplicando las reglas tipadas en Scala (`SilverRules`) se depuraron ambas entidades:
* **Clientes (`silver_customers`):** Filtrado de IDs nulos y edades inválidas, deduplicación por `customer_id`, normalización de `segment` (`VIP`, `BASICO`, `ESTANDAR`) y saneamiento de correos sin `@`. Se pasó de **167** registros brutos a **134 clientes válidos** (33 registros descartados, un **19,76%**).
* **Pedidos (`silver_orders_shipments`):** Filtrado de IDs nulos, cantidades y precios `<= 0`, imputación de `actual_delivery_days` nulos con `promised_delivery_days`, cálculo de `gross_amount`, `total_order_value`, `delay_days` e `is_on_time`, deduplicación por `order_id` y verificación de integridad referencial contra `silver_customers` mediante `.joinWith`. Se pasó de **853** registros brutos a **609 pedidos válidos**.

![Ejecución en Scala y conteos finales de la capa Silver](./images/05_silver_scala_datasets.png)

---

## 4. Capa Gold, Preguntas de Negocio y Optimización Delta

Sobre las tablas limpias de Silver se construyeron los **3 Datamarts** en el Lakehouse `iberian_logistics_lh`:
* `gold_dm_sales_performance`: **361 filas**
* `gold_dm_logistics_sla`: **110 filas**
* `gold_dm_customer_360_rfm`: **129 filas**

![Creación de los 3 Datamarts en capa Gold](./images/06_gold_datamarts.png)

### Pregunta 1: Top 5 combinaciones Ciudad + Categoría con mayor facturación total y ticket medio

| Posición | Ciudad | Categoría | Pedidos Totales | Facturación Total (€) | Ticket Medio (€) |
| :---: | :--- | :--- | :---: | :---: | :---: |
| 1 | **Bilbao** | **Moda** | 22 | **33.259,08 €** | 1.511,78 € |
| 2 | **Zaragoza** | **Electrónica** | 18 | **33.002,19 €** | 1.833,46 € |
| 3 | **Barcelona** | **Electrónica** | 17 | **32.312,99 €** | 1.900,76 € |
| 4 | **Bilbao** | **Alimentación** | 19 | **31.508,37 €** | 1.658,34 € |
| 5 | **Bilbao** | **Deportes** | 20 | **27.769,53 €** | 1.388,48 € |

**Conclusión de negocio:** **Bilbao** domina el volumen comercial ocupando 3 de las 5 posiciones del ranking (Moda, Alimentación y Deportes), mientras que la categoría **Electrónica** en Zaragoza y Barcelona genera los tickets medios más elevados del negocio (superando los 1.830 € por pedido).

![Resultado SQL Pregunta 1](./images/07_sql_p1_top5_ventas.png)

### Pregunta 2: Operador logístico (`carrier`) con peor % de SLA On-Time en envíos `DELIVERED` y retraso medio

| Operador (`carrier`) | Envíos `DELIVERED` | SLA On-Time Ponderado (%) | Retraso Medio (Días) |
| :--- | :---: | :---: | :---: |
| **TransNorte** *(Peor)* | 82 | **57,32 %** | **1,05 días** |
| RápidoSur | 62 | 62,90 % | 0,58 días |
| EcoLogix | 56 | 64,29 % | 1,00 días |
| ExpressIberia *(Mejor)* | 59 | 66,10 % | 0,80 días |

**Conclusión de negocio:** **TransNorte** presenta el peor desempeño operativo con solo un **57,32 %** de entregas a tiempo y un retraso medio de **1,05 días**, siendo además el operador al que se le asigna el mayor volumen de envíos entregados (82). Se recomienda renegociar el contrato de nivel de servicio (SLA) o redistribuir parte de su carga hacia **ExpressIberia** (66,10 %) y **RápidoSur** (menor retraso medio con 0,58 días).

![Resultado SQL Pregunta 2](./images/08_sql_p2_sla_carrier.png)

### Pregunta 3: Distribución de clientes por `rfm_tier` y LTV acumulado

| Segmento RFM (`rfm_tier`) | Nº Clientes | LTV Acumulado (€) | LTV Medio (€) |
| :--- | :---: | :---: | :---: |
| **Champion** | 28 | **225.261,77 €** | 8.045,06 € |
| **Loyal High-Value** | 31 | **209.658,34 €** | 6.763,17 € |
| **Regular** | 50 | **143.544,39 €** | 2.870,89 € |
| **At Risk / Churn** | 20 | **58.922,40 €** | 2.946,12 € |
| **Total Cartera Activa** | **129** | **637.386,90 €** | **4.940,98 €** |

**Conclusión de negocio:** Los 59 clientes de los segmentos **Champion** (28) y **Loyal High-Value** (31) representan el **68,23 % del LTV total** (434.920,11 €). Por otro lado, existen **20 clientes en riesgo de fuga (`At Risk / Churn`)** con un LTV acumulado de **58.922,40 €** (un LTV medio superior al del cliente Regular), sobre los cuales conviene activar campañas inmediatas de retención.

![Resultado SQL Pregunta 3](./images/09_sql_p3_rfm_ltv.png)

### Pregunta 4: Porcentaje de pedidos de Bronze descartados al pasar a Silver

| Pedidos en Bronze | Pedidos en Silver | Pedidos Descartados | Porcentaje Descartado (%) |
| :---: | :---: | :---: | :---: |
| 853 | 609 | **244** | **28,60 %** |

**Conclusión de negocio:** Casi un tercio de los registros de pedidos ingeridos (**28,60 %**) presentaba defectos críticos de calidad (duplicados, importes o cantidades negativas, `customer_id` nulos o clientes inexistentes en la tabla maestra), lo que justifica implantar validaciones en origen en el sistema transaccional de e-commerce.

![Resultado SQL Pregunta 4](./images/10_sql_p4_descarte_silver.png)

### Optimización Física Delta (`OPTIMIZE ... ZORDER BY`)

Antes de la explotación en Power BI se ejecutó `OPTIMIZE ... ZORDER BY` sobre las tres tablas Gold (`(year_month, city, product_category)`, `(carrier, city)` y `(rfm_tier, city)`) para compactar los ficheros Parquet generados por los Workers y acelerar el *data skipping* en las consultas analíticas.

![Compactación Delta y ZORDER BY en tablas Gold](./images/11_delta_optimize_zorder.png)

---

## 5. Visualización en Power BI y Despliegue en Fabric App

El cuadro de mando ejecutivo se construyó en **Power BI Desktop** (`Iberian_Logistics_Dashboard.pbix`) conectado al punto de conexión de análisis SQL de `iberian_logistics_lh`, estructurado en **3 páginas independientes** con medidas DAX ponderadas:

1. **Página 1 — Comercial y Ventas:** Evolución mensual de la facturación, ranking por categoría y tabla interactiva por ciudad y categoría.
   ![Dashboard Power BI - Comercial y Ventas](./images/12_pbi_ventas.png)
2. **Página 2 — Operaciones y SLA Logístico:** Comparativa de cumplimiento de SLA On-Time, retraso medio por operador y matriz detallada por ciudad.
   ![Dashboard Power BI - Operaciones y SLA](./images/13_pbi_sla.png)
3. **Página 3 — Fidelización y Cliente 360 (RFM):** Distribución de la cartera por `rfm_tier`, peso del LTV acumulado y listado priorizado de clientes `At Risk / Churn`.
   ![Dashboard Power BI - Fidelización RFM](./images/14_pbi_rfm.png)

Finalmente, el informe se publicó en el área de trabajo **`WS_Iberian_Logisticss`** y se empaquetó dentro de una **Aplicación de Microsoft Fabric (Fabric App)** para ofrecer un punto de acceso unificado y gobernable a dirección.

![Aplicación publicada en Microsoft Fabric](./images/15_fabric_org_app.png)