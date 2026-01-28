# Guía de Inicio Rápido - Pipeline con Manejo de Errores

## 🚀 Instalación Rápida

```bash
# 1. Crear entorno virtual
python -m venv venv

# 2. Activar entorno virtual
# En Linux/Mac:
source venv/bin/activate
# En Windows:
venv\Scripts\activate

# 3. Instalar dependencias
pip install -r requirements.txt
```

## 📝 Primeros Pasos

### Ejecutar Ejemplos Básicos
```bash
python ejemplos/ejemplo_basico.py
```

### Ejecutar Ejemplos Avanzados
```bash
python ejemplos/ejemplo_avanzado.py
```

### Ejecutar Caso Real (ETL)
```bash
python ejemplos/ejemplo_real.py
```

### Ejecutar el Pipeline Principal
```bash
python pipeline.py
```

## 🎯 Uso en tu Propio Código

### Ejemplo Mínimo

```python
from pipeline import PipelineAvanzado

# Definir tus funciones
def mi_paso_1():
    print("Ejecutando paso 1")
    return True

def mi_paso_2():
    print("Ejecutando paso 2")
    return True

# Crear el pipeline
pipeline = PipelineAvanzado(
    max_retries=3,
    retry_delay=1
)

# Ejecutar
pasos = {
    'paso_1': mi_paso_1,
    'paso_2': mi_paso_2
}

pipeline.ejecutar(pasos)
```

### Ejemplo con Manejo de Errores

```python
from pipeline import PipelineAvanzado, PipelineError, ErrorType

def paso_que_puede_fallar():
    # Simular operación que puede fallar
    import random
    if random.random() < 0.3:
        raise ConnectionError("Fallo de conexión")
    return True

pipeline = PipelineAvanzado(max_retries=3, retry_delay=1)

try:
    pipeline.ejecutar_paso_con_retry(
        "mi_paso",
        paso_que_puede_fallar,
        error_type=ErrorType.TRANSIENT
    )
    print("Éxito!")
except PipelineError as e:
    print(f"Error: {e.mensaje}")
```

## 🔧 Configuración del Pipeline

### Parámetros Principales

| Parámetro | Descripción | Valor por Defecto |
|-----------|-------------|-------------------|
| `max_retries` | Número máximo de reintentos | 3 |
| `retry_delay` | Tiempo base entre reintentos (segundos) | 1.0 |
| `timeout` | Timeout para cada paso (segundos) | 30 |
| `enable_circuit_breaker` | Activar circuit breaker | True |

### Tipos de Error

- `ErrorType.TRANSIENT`: Error temporal, reintentar
- `ErrorType.PERMANENT`: Error permanente, abortar
- `ErrorType.VALIDATION`: Error de validación, abortar
- `ErrorType.TIMEOUT`: Timeout, reintentar con límite

## 📊 Métricas Disponibles

El pipeline automáticamente rastrea:
- Total de pasos ejecutados
- Pasos exitosos
- Pasos fallidos
- Reintentos totales
- Tasa de éxito

Accede a las métricas con:
```python
pipeline.metricas
```

## 🐛 Debugging

### Aumentar Nivel de Log

```python
import logging
logging.basicConfig(level=logging.DEBUG)
```

### Ver Stack Traces Completos

Los errores incluyen información completa del contexto:
```python
try:
    pipeline.ejecutar(pasos)
except PipelineError as e:
    print(f"Paso: {e.paso}")
    print(f"Tipo: {e.error_type.value}")
    print(f"Mensaje: {e.mensaje}")
```

## 💡 Mejores Prácticas

1. **Siempre especifica el tipo de error**: Ayuda al pipeline a decidir si reintentar
2. **Usa funciones idempotentes**: Los pasos pueden ejecutarse múltiples veces
3. **Implementa timeouts**: Evita que un paso se cuelgue indefinidamente
4. **Monitorea las métricas**: Identifica cuellos de botella
5. **Maneja los circuit breakers**: Previene cascadas de fallos

## 🆘 Solución de Problemas

### El pipeline se queda colgado
- Verifica que tus funciones tengan timeouts
- Revisa si hay loops infinitos

### Demasiados reintentos
- Reduce `max_retries`
- Verifica el tipo de error (¿debería ser PERMANENT?)

### Circuit breaker se activa constantemente
- Revisa la estabilidad de servicios externos
- Considera aumentar `circuit_breaker_threshold`

### Los errores no se registran
- Verifica el nivel de logging
- Asegúrate de que las excepciones se propaguen correctamente

## 📚 Recursos Adicionales

- Ver README.md para documentación completa
- Revisar ejemplos en carpeta `ejemplos/`
- Leer comentarios en `pipeline.py`

## 🎓 Ejercicios Sugeridos

1. **Básico**: Modifica `ejemplo_basico.py` para agregar tu propio paso
2. **Intermedio**: Implementa un paso con validación de datos en `ejemplo_avanzado.py`
3. **Avanzado**: Crea tu propio pipeline ETL basado en `ejemplo_real.py`

## 📞 Soporte

Si encuentras problemas:
1. Revisa los logs en detalle
2. Compara con los ejemplos incluidos
3. Verifica que todas las dependencias estén instaladas

---

**¡Listo para empezar!** Ejecuta `python ejemplos/ejemplo_basico.py` para ver el pipeline en acción.
