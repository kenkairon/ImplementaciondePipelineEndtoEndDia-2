# Pipeline Básico con Manejo de Errores
| Autor            | Fecha        | Día |
|------------------|--------------|----------|
| **Carlos Vásquez** |28 Enero 2026 | 2| 
## Descripción

Este ejercicio tiene como objetivo diseñar e implementar un pipeline básico de procesamiento de datos con manejo robusto de errores. Aprenderás a crear pipelines resilientes que puedan manejar fallos de manera apropiada, implementar estrategias de recuperación y tomar decisiones sobre cuándo reintentar operaciones fallidas.

## Objetivos de Aprendizaje

- Diseñar pipelines de procesamiento de datos modulares
- Implementar manejo de errores comprehensivo
- Diferenciar entre fallos recuperables y no recuperables
- Aplicar estrategias de retry y circuit breaker
- Implementar logging efectivo para debugging

## Requerimientos

- **Conocimiento básico de Python**: Funciones, excepciones, clases
- **Familiaridad con conceptos de logging**: Niveles de log, formateo
- **Comprensión de sistemas distribuidos**: Fallos de red, timeout, idempotencia

## Estructura del Proyecto

```
pipeline-error-handling/
├── README.md
├── QUICKSTART.md
├── pipeline.py
├── requirements.txt
└── ejemplos/
    ├── ejemplo_basico.py
    ├── ejemplo_avanzado.py
    └── ejemplo_real.py
```

## Conceptos Clave

### Pipeline que falla silenciosamente vs Pipeline con buen manejo de errores

| Aspecto | Fallo Silencioso | Buen Manejo de Errores |
|---------|------------------|------------------------|
| **Visibilidad** | No sabes que algo falló | Logs detallados, alertas |
| **Debugging** | Imposible rastrear el problema | Stack traces, contexto completo |
| **Recuperación** | Datos perdidos o corruptos | Retry automático, fallback |
| **Monitoreo** | Sin métricas de salud | Métricas de éxito/fallo |
| **Impacto** | Errores cascada en downstream | Contención de errores |

### Cuándo Reintentar vs Abortar

#### ✅ Reintentar cuando:
- **Errores transitorios**: Timeout de red, rate limiting
- **Recursos temporalmente no disponibles**: Base de datos ocupada
- **Errores idempotentes**: La operación puede repetirse sin efectos secundarios
- **Fallos intermitentes**: Servicios externos con disponibilidad variable

#### ❌ Abortar cuando:
- **Errores de validación**: Datos malformados, esquema inválido
- **Errores de autenticación/autorización**: Credenciales incorrectas
- **Errores de lógica de negocio**: Violación de reglas de negocio
- **Recursos permanentemente no disponibles**: Endpoint deprecado
- **Después de N intentos fallidos**: Evitar loops infinitos

## Instalación

```bash
# Crear entorno virtual
python -m venv venv
source venv/bin/activate  # En Windows: venv\Scripts\activate

# Instalar dependencias
pip install -r requirements.txt
```

## Uso

### Ejemplo Básico

```python
from pipeline import ejecutar_pipeline_con_errores, pipeline_simple

# Ejecutar pipeline básico
ejecutar_pipeline_con_errores(pipeline_simple)
```

### Ejemplo con Configuración de Retry

```python
from pipeline import PipelineAvanzado

pipeline = PipelineAvanzado(
    max_retries=3,
    retry_delay=2,
    timeout=30
)

pipeline.ejecutar()
```

## Ejercicios

### Nivel 1: Básico
1. Implementa el pipeline simple con try-except
2. Agrega logging básico
3. Simula diferentes tipos de errores

### Nivel 2: Intermedio
4. Implementa lógica de retry con backoff exponencial
5. Agrega timeout a cada paso
6. Crea un sistema de notificaciones de error

### Nivel 3: Avanzado
7. Implementa circuit breaker pattern
8. Agrega métricas de observabilidad
9. Crea un sistema de rollback

## Preguntas de Verificación

### 1. ¿Qué diferencia hay entre un pipeline que falla silenciosamente y uno con buen manejo de errores?

**Respuesta:**

Un **pipeline que falla silenciosamente** es peligroso porque:
- Oculta problemas que pueden causar corrupción de datos
- Dificulta enormemente el debugging
- No proporciona información sobre qué salió mal
- Puede causar efectos en cascada en sistemas downstream
- Imposibilita el monitoreo efectivo del sistema

Un **pipeline con buen manejo de errores**:
- Proporciona visibilidad completa de qué está sucediendo
- Incluye logs detallados con contexto (qué paso falló, por qué, cuándo)
- Permite recuperación automática mediante retry
- Facilita el debugging con stack traces completos
- Habilita métricas para monitoreo proactivo
- Contiene los errores para evitar propagación
- Permite alertas automáticas a equipos de operaciones

**Ejemplo de fallo silencioso:**
```python
def pipeline_malo():
    try:
        procesar_datos()
    except:
        pass  # ❌ Error ignorado completamente
```

**Ejemplo de buen manejo:**
```python
def pipeline_bueno():
    try:
        procesar_datos()
    except Exception as e:
        logger.error(f"Error en procesamiento: {e}")
        notificar_equipo(e)
        intentar_recuperacion()
```

### 2. ¿Cómo decidirías cuándo reintentar vs abortar una ejecución?

**Respuesta:**

La decisión debe basarse en varios factores:

#### A) Naturaleza del Error

**Reintentar para errores transitorios:**
- Timeouts de red
- Rate limiting (429 Too Many Requests)
- Recursos temporalmente no disponibles
- Congestión temporal del sistema
- Fallos intermitentes de servicios externos

**Abortar para errores permanentes:**
- Errores de validación de datos
- Credenciales inválidas
- Recursos que no existen (404 Not Found)
- Violaciones de reglas de negocio
- Errores de sintaxis o lógica en el código

#### B) Idempotencia

**Reintentar solo si la operación es idempotente:**
- Operaciones de lectura (GET)
- Operaciones con tokens de idempotencia
- Operaciones que verifican estado antes de ejecutar

**No reintentar si no es idempotente:**
- Crear registros sin verificación de duplicados
- Procesar pagos sin control de duplicación
- Enviar notificaciones sin deduplicación

#### C) Impacto en el Sistema

**Considerar reintentar:**
- Si el impacto de no completar es alto
- Si hay tiempo disponible antes del deadline
- Si el sistema puede manejar la carga adicional

**Considerar abortar:**
- Si los reintentos pueden sobrecargar el sistema
- Si el deadline ya pasó
- Si el circuit breaker está abierto

#### D) Límites Prácticos

**Establecer límites claros:**
```python
MAX_RETRIES = 3  # Número máximo de reintentos
TIMEOUT_PER_RETRY = 30  # Timeout por intento
TOTAL_TIMEOUT = 120  # Timeout total para todos los intentos
```

#### E) Estrategia de Decisión

```python
def decidir_accion(error, intento):
    # 1. Clasificar el error
    if isinstance(error, (ConnectionError, TimeoutError)):
        error_type = "TRANSITORIO"
    elif isinstance(error, ValueError):
        error_type = "VALIDACION"
    else:
        error_type = "DESCONOCIDO"
    
    # 2. Verificar límites
    if intento >= MAX_RETRIES:
        return "ABORTAR"
    
    # 3. Decidir según tipo
    if error_type == "TRANSITORIO":
        return "REINTENTAR"
    elif error_type == "VALIDACION":
        return "ABORTAR"
    else:
        # Para errores desconocidos, reintentar con límite
        return "REINTENTAR" if intento < 2 else "ABORTAR"
```

#### F) Mejores Prácticas

1. **Backoff Exponencial**: Aumentar el tiempo entre reintentos
2. **Jitter**: Agregar aleatoriedad para evitar thundering herd
3. **Circuit Breaker**: Dejar de intentar después de muchos fallos
4. **Logging Completo**: Registrar cada decisión y su razón
5. **Métricas**: Monitorear tasas de retry y éxito

## Ejecutar Ejemplos

```bash
# Ejemplos básicos
python ejemplos/ejemplo_basico.py

# Ejemplos avanzados (retry, backoff, circuit breaker)
python ejemplos/ejemplo_avanzado.py

# Caso real de uso (ETL con API)
python ejemplos/ejemplo_real.py

# Pipeline principal
python pipeline.py
```

## Mejores Prácticas

- 🎯 **Fail Fast**: Detecta errores tempranamente
- 📊 **Log Contextual**: Incluye información relevante en cada log
- 🔄 **Idempotencia**: Diseña operaciones que puedan repetirse de forma segura
- ⚡ **Circuit Breaker**: Previene cascadas de fallos
- 📈 **Métricas**: Monitorea tasas de éxito/fallo
- 🚨 **Alertas**: Notifica problemas críticos inmediatamente
- ⏱️ **Timeouts**: Establece límites de tiempo para cada operación
- 🔍 **Observabilidad**: Implementa trazabilidad end-to-end

## Patrones de Diseño Implementados

### 1. Retry Pattern
Reintenta operaciones fallidas con backoff exponencial:
```python
for intento in range(max_retries):
    try:
        return ejecutar_operacion()
    except ErrorTransitorio:
        time.sleep(retry_delay * (2 ** intento))
```

### 2. Circuit Breaker Pattern
Previene llamadas a servicios que están fallando:
```python
if circuit_breaker_failures > threshold:
    circuit_open = True
    raise CircuitBreakerOpen()
```

### 3. Timeout Pattern
Limita el tiempo de ejecución de cada paso:
```python
with timeout(30):
    ejecutar_paso()
```

## Métricas Implementadas

El pipeline rastrea automáticamente:
- Total de pasos ejecutados
- Pasos exitosos vs fallidos
- Número de reintentos
- Tasa de éxito
- Tiempo de ejecución

Acceso a métricas:
```python
pipeline.metricas
# {
#     'total_pasos': 5,
#     'pasos_exitosos': 4,
#     'pasos_fallidos': 1,
#     'reintentos_totales': 3
# }
```

## Troubleshooting

### Problema: El pipeline se queda colgado
**Solución**: Implementa timeouts en cada paso

### Problema: Demasiados reintentos
**Solución**: Verifica el tipo de error y ajusta `max_retries`

### Problema: Circuit breaker se activa constantemente
**Solución**: Revisa la estabilidad de servicios externos

### Problema: Los logs no muestran información útil
**Solución**: Aumenta el nivel de logging a DEBUG

## test Evidencia
![test](images.png)
