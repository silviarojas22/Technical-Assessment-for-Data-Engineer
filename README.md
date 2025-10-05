# Pipeline ETL para Migración Financiera

Este repositorio contiene una solución de Ingeniería de Datos diseñada para validar y limpiar asientos contables financieros, garantizando el cumplimiento del principio de **Partida Doble** (`sum(débitos) = sum(créditos)`) antes de la migración a un nuevo sistema ERP.

---

## Arquitectura

El flujo de trabajo simula un entorno de orquestación con **Apache Airflow**, separando claramente la lógica de negocio del pipeline:

- **`data_migration_flow.py`**: Contiene la lógica central del pipeline, incluyendo funciones de Python y SQL para ingesta, transformación, validación de calidad y limpieza contable.

- **`data_migration_dag.py`**: Define el DAG secuencial utilizando `PythonOperator` y `DummyOperator`, permitiendo la ejecución del flujo en un entorno local de prueba o de AirFlow si esta disponible.

---

## Configuración y Ejecución

### Requisitos Previos

- Python 3.8 o superior
- PostgreSQL en ejecución
- Base de datos `transactions_rappi` creada en PostgreSQL

### Instalación de Dependencias

Se recomienda utilizar un entorno virtual para aislar las dependencias:

```bash
# Crear y activar el ambiente virtual (macOS/Linux)
python3 -m venv data_migration_venv
source data_migration_venv/bin/activate

# Instalar dependencias
pip3 install -r requirements.txt
```

### Configuración de la Base de Datos

Antes de ejecutar el pipeline, cree la base de datos en PostgreSQL:

```sql
CREATE DATABASE transactions_rappi;
```

Asegúrese de que la configuración en `DB_CONFIG` corresponda con sus credenciales locales.
revisar .env.example para mas detalles 

---

## Ejecución del Pipeline

Verifique que PostgreSQL esté corriendo y que los archivos CSV estén en la ruta correcta. Ejecute:

```bash
python3 src/data_migration_dag.py
```

---

## Validación y Calidad de Datos

### Chequeo de Integridad

El pipeline incluye un mecanismo de **Alerta de Calidad** que:

- Detiene la ejecución si más del **5%** de los registros son inválidos (fechas incorrectas o cuentas inexistentes)
- Lanza una excepción para prevenir migraciones con datos de baja calidad

### Limpieza de Datos

La tarea `validate_balances` realiza una limpieza exhaustiva:

- El **100%** de las transacciones descuadradas son eliminadas permanentemente de la tabla staging
- Solo se migran transacciones que cumplen con el principio de Partida Doble

---

## Resultados

Al finalizar, el pipeline genera `migration_report.txt` con dos secciones clave:

### 1. Resumen de Cuentas
Muestra los saldos finales de todas las transacciones válidas y balanceadas, listas para migración.

### 2. Asientos Descuadrados (Top 10)
Lista las 10 transacciones con mayor discrepancia, identificadas para auditoría y corrección manual.

---

## Estructura del Proyecto

```
.
├── data_migration_flow.py    # Lógica de negocio del pipeline
├── data_migration_dag.py     # Definición del DAG y orquestación
├── migration_report.txt      # Reporte generado (post-ejecución)
└── README.md                 # Este archivo
```

---

## Próximos Pasos

- Integrar con Apache Airflow en producción
- Implementar notificaciones automáticas para registros descuadrados