# CookPilot — Inteligencia de Negocios y Big Data

Proyecto académico de **Base de Datos Avanzadas y Big Data**.

[Informe final del proyecto](2026-2_ISC-Informe_Proyecto_Final_BASAV.pdf) · [Guía de Spark](bigdata/README.md) · [Abrir notebook en Google Colab](https://colab.research.google.com/github/Paz1CP/CookPilot-BI-BigData/blob/main/bigdata/E-06_CookPilot_BigData_Colab.ipynb)

## 1. Descripción

Este proyecto implementa una solución integrada de Inteligencia de Negocios (BI) y procesamiento Big Data sobre información de CookPilot, una plataforma de planificación y preparación de recetas.

La solución utiliza un almacén dimensional implementado en **SQL Server 2022**, un informe interactivo desarrollado con **Power BI** y un proceso de análisis mediante **Apache Spark 4.2.0 y PySpark**.

El conjunto de datos combina información de catálogo importada de CookPilot y actividad sintética de 100 usuarios, generada para el periodo del 23 de marzo al 23 de septiembre de 2026. El procesamiento puede reproducirse localmente con SQL Server o en Google Colab mediante un snapshot Apache Parquet.

| Registros de hechos | Usuarios sintéticos | Preguntas de negocio | Páginas BI |
|---:|---:|---:|---:|
| 181 691 | 100 | 12 | 4 |

### Arquitectura implementada

```mermaid
flowchart TD
    A["Catálogo PostgreSQL + actividad sintética"] --> B["Python · ETL"]
    B --> C["SQL Server 2022 · modelo operacional y dimensional"]
    C --> D["Power BI · 4 páginas / 12 preguntas"]
    C --> E["Spark local · JDBC"]
    C --> F["Snapshot de 8 tablas · Parquet + manifiesto"]
    F --> G["Google Colab · PySpark"]
    E --> H["Validación · EDA · análisis A, B y C"]
    G --> H
    H --> I["CSV · PNG · JSON"]
    G --> J["ZIP de evidencias"]
```

El almacén dimensional es relacional y reside en SQL Server. El snapshot Parquet permite ejecutar los análisis sin conexión directa a la base de datos. Spark utiliza procesamiento por lotes en una sola máquina o runtime de Colab, sin un clúster multinodo.

## 2. Tecnologías

| Tecnología | Utilización |
|---|---|
| SQL Server 2022 | Base de datos operacional y almacén dimensional |
| Python | Generación, transformación y carga ETL |
| Power BI Desktop | Modelo semántico, indicadores, operaciones OLAP y dashboards |
| Apache Spark 4.2.0 | Procesamiento analítico paralelo local |
| PySpark | Implementación de análisis Big Data |
| JDBC Microsoft 13.6.0 | Conexión entre Spark y SQL Server |
| ODBC para SQL Server | Conexión del proceso ETL |
| Apache Parquet | Snapshot de ocho fuentes analíticas, con manifiesto de estructura e integridad |
| Google Colab | Reproducción del pipeline sin depender de SQL Server local |
| Matplotlib, Pandas e IPython | Figuras, tablas y presentación progresiva de resultados |
| Rich (opcional) | Paneles y tablas de presentación en terminal |
| Git y Git LFS | Versionado y almacenamiento de archivos de base de datos |

El entorno JDBC local comprobado utilizó Windows 11, Python 3.14.2 y Java 24.0.2. El notebook instala PySpark 4.2.0 y las dependencias de visualización en Colab.

## 3. Estructura del repositorio

```text
CookPilot-BI-BigData/
├── README.md
├── 2026-2_ISC-Informe_Proyecto_Final_BASAV.pdf
├── .gitattributes
├── database/
│   ├── E-02_CookPilot_20261009_093937.bak
│   └── E-02_CookPilot_Schema_And_Data.sql
├── etl/
│   └── E-03_seed_cookpilot_sql.py
├── bi/
│   └── E-07_CookPilot_BI.pbix
├── bigdata/
│   ├── README.md
│   ├── E-06_cookpilot_bigdata_spark.py
│   ├── E-06_CookPilot_BigData_Colab.ipynb
│   ├── cookpilot_snapshot_parquet/
│   │   ├── exportar_dataset_parquet.py
│   │   ├── manifest.json
│   │   ├── cookpilot_snapshot_parquet.zip
│   │   └── 8 directorios de fuentes Parquet
│   ├── resultados/       # 18 CSV + reporte JSON
│   ├── graficos/         # 10 PNG
│   └── experimentos/
│       └── E-09_reportes_pruebas_bigdata.zip
└── evidences/
    ├── bi/               # capturas, modelo semántico y OLAP
    └── sql/              # modelo dimensional y validaciones ETL
```

Los dos archivos de `database/` están gestionados mediante Git LFS. Las salidas analíticas y las evidencias visuales se organizan mediante los prefijos E-08 y E-10.

## 4. Descargar el proyecto

El repositorio es público. Para clonar la solución completa, tener instalados Git y Git LFS. Para reproducir únicamente Spark en Colab basta el notebook y el ZIP Parquet.

Desde PowerShell:

```powershell
git lfs install
```

```powershell
git clone https://github.com/Paz1CP/CookPilot-BI-BigData.git
```

```powershell
cd CookPilot-BI-BigData
```

```powershell
git lfs pull
```

Después de clonar, verificar que ambos archivos de `database/` hayan sido descargados completamente y no contengan únicamente los punteros de Git LFS.

```powershell
Get-Item ".\database\E-02_CookPilot_20261009_093937.bak", ".\database\E-02_CookPilot_Schema_And_Data.sql" | Select-Object Name,Length
```

Los tamaños registrados de los archivos originales son:

- Respaldo SQL Server: **118 616 064 bytes**.
- Script SQL con esquema y datos: **369 657 142 bytes**.

## 5. Preparación de SQL Server

### 5.1. Requisitos

Instalar SQL Server 2022, preferentemente Developer para el entorno académico, y SQL Server Management Studio (SSMS).

Se necesita una instancia local accesible mediante autenticación de Windows.

El entorno original utiliza:

- Servidor SQL: `localhost`.
- Base de datos: `CookPilot`.
- Puerto TCP para Spark: `1433`.
- Autenticación: integrada de Windows.

Si SQL Server utiliza otro puerto o instancia, será necesario ajustar la conexión para Power BI y Spark. El programa ETL actual utiliza los valores de servidor y base definidos dentro de su código.

### 5.2. Restaurar la base de datos

**Método recomendado: archivo `.bak`.**

El archivo `database/E-02_CookPilot_20261009_093937.bak` contiene la base de datos preparada para el proyecto, incluyendo la estructura relacional, los registros operacionales y las tablas del almacén dimensional.

En SSMS:

1. Conectarse a SQL Server.
2. Abrir el menú contextual de **Databases**.
3. Seleccionar **Restore Database**.
4. En **Source**, seleccionar **Device** y localizar el archivo `.bak`.
5. Establecer `CookPilot` como base de destino.
6. Revisar la sección **Files** y ajustar las rutas de los archivos de datos y registro a las ubicaciones válidas del nuevo servidor.
7. Confirmar la restauración.

Si la base `CookPilot` ya existe, no sobrescribirla sin un respaldo previo y una decisión explícita.

El archivo debe encontrarse en una ruta accesible para el servicio de SQL Server. Si es necesario, copiarlo a una carpeta local que tenga los permisos correspondientes.

Puede comprobarse el respaldo mediante SQL:

```sql
RESTORE VERIFYONLY
FROM DISK = N'C:\ruta\E-02_CookPilot_20261009_093937.bak'
WITH CHECKSUM;
```

Sustituir `C:\ruta\` por la ubicación real del archivo.

Esta comprobación no reemplaza una restauración efectiva, pero permite verificar determinadas condiciones de integridad y legibilidad del respaldo.

### 5.3. Alternativa: importar el script SQL

También se incluye:

`database/E-02_CookPilot_Schema_And_Data.sql`

El archivo permite disponer de la estructura y los datos exportados en formato SQL.

Para utilizarlo, debe comprobarse primero el encabezado del script, especialmente las instrucciones de creación o selección de base de datos.

Puede ejecutarse desde SSMS o mediante `sqlcmd`, siempre que el destino sea una instancia compatible y el contexto de base de datos sea el correcto:

```powershell
sqlcmd -S localhost -E -b -i ".\database\E-02_CookPilot_Schema_And_Data.sql"
```

`-E` utiliza autenticación integrada de Windows y `-b` permite devolver un código de error cuando SQL Server informa de un fallo de ejecución.

**No es necesario aplicar el `.sql` después de restaurar el `.bak`.** Son dos alternativas para disponer de la base. Ejecutarlas ambas sobre las mismas tablas podría provocar conflictos o registros duplicados.

### 5.4. Comprobar los datos

En SSMS ejecutar:

```sql
USE CookPilot;

SELECT
    (SELECT COUNT(*) FROM dbo.fact_planning) AS planificaciones,
    (SELECT COUNT(*) FROM dbo.fact_shopping_item) AS productos_compra,
    (SELECT COUNT(*) FROM dbo.fact_cooking_session) AS sesiones_cocina,
    (SELECT COUNT(*) FROM dbo.dim_user) AS usuarios,
    (SELECT COUNT(*) FROM dbo.dim_date) AS fechas;
```

Para el conjunto evaluado:

| Entidad | Total esperado |
|---|---:|
| Planificaciones | 23 769 |
| Productos de compra | 144 829 |
| Sesiones de cocina | 13 093 |
| Usuarios sintéticos | 100 |
| Fechas | 185 |

El almacén dimensional utiliza tres tablas de hechos y nueve dimensiones dentro del esquema `dbo`.

## 6. Proceso ETL y generación de datos

El programa ETL del proyecto es:

`etl/E-03_seed_cookpilot_sql.py`

Sus funciones principales son:

- Leer información de catálogo desde una exportación SQL de PostgreSQL.
- Transformar los registros para el modelo de SQL Server.
- Generar actividad sintética para 100 usuarios mediante una semilla fija.
- Poblar las tablas operacionales y el almacén dimensional.
- Validar tablas, columnas, claves primarias, relaciones y recuentos.
- Confirmar la carga mediante una transacción, con reversión ante errores.

La simulación utiliza la semilla `20260923` y el periodo comprendido entre el 23 de marzo y el 23 de septiembre de 2026.

### 6.1. Dependencias del ETL

Se requiere Python y un controlador ODBC compatible con SQL Server. El programa prefiere Microsoft ODBC Driver 18 o 17.

Instalar `pyodbc`:

```powershell
python -m pip install pyodbc
```

El script también puede intentar instalar esta dependencia automáticamente si no la encuentra.

### 6.2. Origen requerido para reconstruir los datos

El ETL utiliza una exportación PostgreSQL original. En el entorno donde se desarrolló, buscaba preferentemente:

`backup_cookpilot_prod_2026-10-03_16-04-24.sql`

En ausencia de ese archivo, puede buscar una exportación `backup_cookpilot_dev_*.sql` en la carpeta Descargas.

**El archivo PostgreSQL original no forma parte de este repositorio.** Por tanto, el script ETL documenta el método utilizado, pero reconstruir la carga directamente desde su fuente original requiere disponer de esa exportación.

Para reproducir los análisis sin depender de dicha fuente externa, se recomienda restaurar el respaldo SQL Server incluido en `database/`.

### 6.3. Ejecutar el ETL desde su fuente original

Este procedimiento es **opcional y destructivo para los datos actuales**: el programa elimina y sustituye los registros de las tablas que administra antes de confirmar una carga válida.

Solo debe ejecutarse sobre una base preparada para reconstrucción, con respaldo previo, esquema compatible y archivo PostgreSQL de origen disponible.

Desde la raíz del repositorio:

```powershell
python ".\etl\E-03_seed_cookpilot_sql.py" --dump "C:\ruta\backup_cookpilot_prod_2026-10-03_16-04-24.sql" --confirm-reset
```

`--dump` indica la ubicación de la exportación original y `--confirm-reset` autoriza explícitamente la sustitución transaccional de los registros.

El programa verifica la estructura antes de modificar los datos y utiliza `COMMIT` o `ROLLBACK` según el resultado de las validaciones.

En el entorno original, el reporte ETL se guardaba como `cookpilot_etl_report.json` en la carpeta Descargas. No se incluye una copia de ese reporte dentro de este repositorio.

**Si se restauró el `.bak` proporcionado, no hace falta ejecutar nuevamente el ETL.** La base ya contiene los datos procesados utilizados en el proyecto.

## 7. Solución de Inteligencia de Negocios

Archivo: [E-07_CookPilot_BI.pbix](bi/E-07_CookPilot_BI.pbix).

El diseño de la exposición organiza las doce preguntas de negocio en cuatro páginas temáticas:

| Página | Preguntas | Contenido |
|---|---|---|
| Planificación | PN-01, PN-02, PN-04 | Actividad semanal, alcance de categorías y recurrencia mensual |
| Nutrición | PN-03, PN-05, PN-12 | Porciones, compatibilidad temporal y desviación calórica |
| Compras e ingredientes | PN-06, PN-07, PN-08 | Adquisición, ingredientes requeridos y productos por lista |
| Sesiones de cocina | PN-09, PN-10, PN-11 | Finalización, duración y precisión temporal |

Las dos primeras páginas separan el antiguo panel de planificación y nutrición para ampliar sus visuales, conservando las preguntas de negocio y el modelo semántico. Los segmentadores y botones de navegación permiten explorar los datos por temática.

Para reproducir el informe:

1. Instalar Power BI Desktop y restaurar la base de datos incluida.
2. Abrir el archivo PBIX.
3. Comprobar el origen SQL Server desde **Archivo → Opciones y configuración → Configuración de origen de datos**.
4. Ajustar servidor y credenciales si corresponde; actualizar el modelo.

### Evidencias visuales de Power BI

Las siguientes capturas son las evidencias que ya están publicadas en el repositorio. Corresponden al diseño anterior de tres paneles; la distribución actual de cuatro páginas se describe en la tabla superior.

**Planificación y nutrición — captura histórica del panel conjunto**

![Panel de planificación y nutrición](evidences/bi/E-07_panel_planificacion_nutricion.png)

**Compras e ingredientes**

![Panel de compras e ingredientes](evidences/bi/E-07_panel_compras_ingredientes.png)

**Sesiones de cocina**

![Panel de sesiones de cocina](evidences/bi/E-07_panel_sesiones_cocina.png)

[Modelo semántico, operaciones OLAP y demás evidencias BI](evidences/bi/).

## 8. Solución Big Data

Dos rutas de ejecución comparten los análisis y formatos de evidencia:

| Modalidad | Fuente | Programa |
|---|---|---|
| Local | SQL Server por JDBC, solo lectura | [Script PySpark](bigdata/E-06_cookpilot_bigdata_spark.py) |
| Google Colab | Snapshot Apache Parquet | [Notebook](bigdata/E-06_CookPilot_BigData_Colab.ipynb) |

### Ejecución en Google Colab

[![Abrir en Google Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Paz1CP/CookPilot-BI-BigData/blob/main/bigdata/E-06_CookPilot_BigData_Colab.ipynb)

1. Descargar el [snapshot Parquet ZIP](bigdata/cookpilot_snapshot_parquet/cookpilot_snapshot_parquet.zip).
2. Abrir el notebook y ejecutar las celdas en orden.
3. Colocar el ZIP en la raíz de Google Drive con su nombre original, o cargarlo directamente cuando el notebook lo solicite.
4. Revisar las tablas, indicadores y figuras al terminar cada análisis. El último bloque permite descargar el ZIP de evidencias.

El snapshot incluye ocho fuentes, un [manifiesto](bigdata/cookpilot_snapshot_parquet/manifest.json) con metadatos y un [exportador](bigdata/cookpilot_snapshot_parquet/exportar_dataset_parquet.py) para regenerarlo a partir de SQL Server.

La ejecución del notebook comprende diez etapas: entorno, snapshot, manifiesto, inicialización y validación, EDA, análisis A, B, C, resumen y exportación. Conserva una sola sesión Spark y muestra los resultados de cada etapa al completarse.

### Ejecución local

Después de preparar SQL Server, Java, Spark y JDBC, desde la raíz del repositorio:

```powershell
$env:JAVA_TOOL_OPTIONS="-Djava.library.path=C:\spark\jdbc"; $env:Path="C:\spark\jdbc;$env:Path"; spark-submit --driver-library-path "C:\spark\jdbc" ".\bigdata\E-06_cookpilot_bigdata_spark.py" --eda --presentacion
```

La opción `--eda` habilita el análisis exploratorio; `--presentacion` activa los paneles y tablas de terminal. Para ejecuciones aisladas y benchmarks se admite `--output` y, para excluir el costo de las imágenes, `--sin-graficos`.

Consultar [la guía técnica de Spark](bigdata/README.md) para instalar dependencias, configurar JDBC y reproducir los experimentos.

### Análisis exploratorio y resultados de negocio

| Etapa | Resultado del conjunto evaluado |
|---|---|
| Calidad y EDA | 8 tablas, 72 columnas auditadas, 69 sin nulos; 10 716 sesiones con duraciones válidas |
| A · Recorrido culinario | 99,48 % de planificaciones con al menos un producto adquirido; 55,06 % con sesión asociada |
| B · Actividad y recurrencia | 83 % de julio a agosto; 86,75 % de agosto a septiembre |
| C · Sesiones de cocina | 81,85 % de finalización; 14,04 % dentro del margen temporal de ±20 % |

La asociación entre planificación y cocina se estima por coincidencia de usuario, receta y una ventana de siete días. Las duraciones registradas corresponden a sesiones simuladas, mientras que las estimaciones proceden del catálogo importado. Los resultados describen el escenario académico.

### Evidencias visuales de Apache Spark

**Análisis A · Recorrido culinario mensual**

![Recorrido culinario mensual](bigdata/graficos/E-08_A_recorrido_culinario.png)

**Análisis B · Recurrencia de planificación**

![Recurrencia mensual](bigdata/graficos/E-08_B_recurrencia.png)

**Análisis C · Finalización por categoría**

![Finalización por categoría](bigdata/graficos/E-08_C_finalizacion_por_categoria.png)

**EDA · Completitud y distribución por categoría**

| Completitud de columnas | Distribución de duraciones |
|---|---|
| ![Completitud](bigdata/graficos/E-08_EDA_completitud.png) | ![Boxplot de duraciones](bigdata/graficos/E-08_EDA_boxplot_duracion.png) |

[Ver las diez figuras](bigdata/graficos/) · [Consultar los resultados CSV](bigdata/resultados/).

| Salida | Análisis A/B/C | Con EDA habilitado |
|---|---:|---:|
| CSV | 8 | 18 |
| PNG | 4 | 10 |
| Reporte JSON | 1 | 1 |

Las cantidades de figuras corresponden a la ejecución con gráficos habilitados y datos suficientes.

## 9. Paquete experimental y evidencias

Las evidencias técnicas pueden localizarse directamente mediante las siguientes rutas:

| Evidencia | Ubicación |
|---|---|
| Base de datos completa | `database/E-02_CookPilot_20261009_093937.bak` |
| Esquema y datos exportados | `database/E-02_CookPilot_Schema_And_Data.sql` |
| Programa ETL | `etl/E-03_seed_cookpilot_sql.py` |
| Informe Power BI | `bi/E-07_CookPilot_BI.pbix` |
| Programa Big Data | `bigdata/E-06_cookpilot_bigdata_spark.py` |
| Notebook Colab | `bigdata/E-06_CookPilot_BigData_Colab.ipynb` |
| Snapshot Parquet y manifiesto | `bigdata/cookpilot_snapshot_parquet/` |
| Informe académico | `2026-2_ISC-Informe_Proyecto_Final_BASAV.pdf` |
| Resultados tabulares Big Data | `bigdata/resultados/` |
| Visualizaciones Big Data | `bigdata/graficos/` |
| Reporte de ejecución Spark | `bigdata/resultados/E-10_reporte_ejecucion.json` |
| Reportes experimentales | `bigdata/experimentos/E-09_reportes_pruebas_bigdata.zip` |
| Evidencias BI | `evidences/bi/` |
| Evidencias SQL y ETL | `evidences/sql/` |

### Experimentos realizados

Se realizaron nueve pruebas de rendimiento, distribuidas entre tres configuraciones de Spark, además de una prueba de fallo controlado y una recuperación manual.

| Núcleos | Particiones | Tiempo promedio |
|---:|---:|---:|
| 1 | 1 | 30,41 s |
| 2 | 4 | 30,51 s |
| 4 | 8 | 27,70 s |

Las nueve ejecuciones comparativas fueron completadas correctamente.

La configuración de cuatro núcleos y ocho particiones obtuvo el menor tiempo promedio, aproximadamente un 8,9 % inferior al escenario de referencia. Los experimentos corresponden a una sola computadora y no demuestran escalabilidad en un clúster multinodo.

Los reportes originales se encuentran en `bigdata/experimentos/E-09_reportes_pruebas_bigdata.zip`.

## 10. Alcance y limitaciones

La implementación corresponde a un escenario académico con catálogo importado y actividad sintética.

El almacenamiento persistente se encuentra en SQL Server, el análisis multidimensional en Power BI y el procesamiento complementario en Apache Spark.

Google Colab proporciona una ruta complementaria de ejecución a partir de Parquet. No se implementaron servicios de producción en la nube, ingesta en tiempo real, almacenamiento distribuido, un clúster multinodo ni recuperación automática ante fallos.

Las pruebas y visualizaciones demuestran el funcionamiento de las soluciones desarrolladas, pero los resultados de actividad y comportamiento no deben interpretarse como métricas comerciales obtenidas de usuarios reales.

Los archivos de base de datos y los resultados que contienen identificadores deben revisarse antes de distribuirse fuera del entorno autorizado del proyecto.
