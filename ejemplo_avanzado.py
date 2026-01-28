"""
Ejemplo Avanzado: Pipeline con Retry, Backoff Exponencial y Circuit Breaker
Este ejemplo muestra técnicas avanzadas de manejo de errores
"""

import sys
import os
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pipeline import PipelineAvanzado, PipelineError, ErrorType
import logging
import time
import random

# Configurar logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def ejemplo_1_pipeline_exitoso():
    """
    Ejemplo 1: Pipeline que se ejecuta exitosamente
    """
    print("\n" + "="*70)
    print("EJEMPLO 1: Pipeline Exitoso")
    print("="*70 + "\n")
    
    pipeline = PipelineAvanzado(
        max_retries=3,
        retry_delay=1,
        timeout=30
    )
    
    # Ejecutar con los pasos por defecto
    pipeline.ejecutar()


def ejemplo_2_retry_con_fallo_transitorio():
    """
    Ejemplo 2: Pipeline con fallo transitorio que se recupera con retry
    """
    print("\n" + "="*70)
    print("EJEMPLO 2: Retry con Fallo Transitorio")
    print("="*70 + "\n")
    
    intento_actual = {'contador': 0}
    
    def paso_con_fallo_transitorio():
        """Falla las primeras 2 veces, luego tiene éxito"""
        intento_actual['contador'] += 1
        logger.info(f"Intento número {intento_actual['contador']}")
        
        if intento_actual['contador'] < 3:
            logger.warning("Simulando fallo transitorio (timeout de red)")
            raise ConnectionError("Timeout al conectar con el servicio")
        
        logger.info("Conexión exitosa!")
        return {"status": "success"}
    
    pipeline = PipelineAvanzado(max_retries=3, retry_delay=0.5)
    
    try:
        pipeline.ejecutar_paso_con_retry(
            "conectar_servicio",
            paso_con_fallo_transitorio,
            error_type=ErrorType.TRANSIENT
        )
        print("\n✓ El paso se recuperó exitosamente después de fallos transitorios")
    except PipelineError as e:
        print(f"\n✗ El paso falló definitivamente: {e}")


def ejemplo_3_fallo_permanente():
    """
    Ejemplo 3: Pipeline con fallo permanente que no debe reintentarse
    """
    print("\n" + "="*70)
    print("EJEMPLO 3: Fallo Permanente (No Reintentar)")
    print("="*70 + "\n")
    
    def paso_con_fallo_validacion():
        """Falla con error de validación - no debe reintentarse"""
        logger.error("Datos inválidos detectados")
        raise ValueError("El campo 'email' no tiene formato válido")
    
    pipeline = PipelineAvanzado(max_retries=3, retry_delay=0.5)
    
    try:
        pipeline.ejecutar_paso_con_retry(
            "validar_datos",
            paso_con_fallo_validacion,
            error_type=ErrorType.VALIDATION  # Error de validación - no reintentar
        )
    except PipelineError as e:
        print(f"\n✓ Correctamente abortado sin reintentos: {e.mensaje}")
        print(f"  Tipo de error: {e.error_type.value}")


def ejemplo_4_backoff_exponencial():
    """
    Ejemplo 4: Demostración de backoff exponencial
    """
    print("\n" + "="*70)
    print("EJEMPLO 4: Backoff Exponencial")
    print("="*70 + "\n")
    
    intento_actual = {'contador': 0}
    
    def paso_que_siempre_falla():
        """Falla para demostrar el backoff exponencial"""
        intento_actual['contador'] += 1
        logger.warning(f"Intento {intento_actual['contador']} fallando...")
        raise ConnectionError("Servicio no disponible")
    
    pipeline = PipelineAvanzado(max_retries=4, retry_delay=1)
    
    print("Observa cómo el tiempo entre reintentos aumenta exponencialmente:")
    print("  Intento 1 -> Espera inicial")
    print("  Intento 2 -> Espera 1s (2^0 * 1)")
    print("  Intento 3 -> Espera 2s (2^1 * 1)")
    print("  Intento 4 -> Espera 4s (2^2 * 1)")
    print("  Intento 5 -> Espera 8s (2^3 * 1)")
    print()
    
    inicio = time.time()
    try:
        pipeline.ejecutar_paso_con_retry(
            "paso_con_backoff",
            paso_que_siempre_falla,
            error_type=ErrorType.TRANSIENT
        )
    except PipelineError:
        duracion_total = time.time() - inicio
        print(f"\n✓ Backoff exponencial demostrado - Tiempo total: {duracion_total:.1f}s")


def ejemplo_5_circuit_breaker():
    """
    Ejemplo 5: Circuit Breaker para prevenir cascadas de fallos
    """
    print("\n" + "="*70)
    print("EJEMPLO 5: Circuit Breaker")
    print("="*70 + "\n")
    
    pipeline = PipelineAvanzado(
        max_retries=1,  # Pocos reintentos para activar el circuit breaker más rápido
        retry_delay=0.2,
        enable_circuit_breaker=True
    )
    
    def paso_que_falla():
        raise ConnectionError("Servicio caído")
    
    pasos_fallidos = {
        'paso_1': paso_que_falla,
        'paso_2': paso_que_falla,
        'paso_3': paso_que_falla,
        'paso_4': paso_que_falla,
        'paso_5': paso_que_falla,
        'paso_6': paso_que_falla,
    }
    
    print("Ejecutando múltiples pasos que fallan...")
    print("El circuit breaker debería abrirse después de 5 fallos\n")
    
    try:
        pipeline.ejecutar(pasos_fallidos)
    except PipelineError as e:
        if "circuit breaker" in e.mensaje.lower():
            print("\n✓ Circuit Breaker activado correctamente!")
            print("  El sistema dejó de intentar ejecutar pasos para prevenir más daños")
        else:
            print(f"\n✗ Pipeline falló: {e.mensaje}")


def ejemplo_6_pipeline_completo_robusto():
    """
    Ejemplo 6: Pipeline completo con diferentes tipos de pasos
    """
    print("\n" + "="*70)
    print("EJEMPLO 6: Pipeline Completo Robusto")
    print("="*70 + "\n")
    
    # Simulación de estado
    estado = {
        'intentos_api': 0,
        'datos_procesados': 0
    }
    
    def extraer_datos_api():
        """Simula extracción de API con posible fallo transitorio"""
        estado['intentos_api'] += 1
        
        # Falla la primera vez, luego funciona
        if estado['intentos_api'] == 1:
            raise ConnectionError("API temporalmente no disponible")
        
        logger.info("Datos extraídos exitosamente de la API")
        return [
            {"id": 1, "nombre": "Producto A", "precio": 100},
            {"id": 2, "nombre": "Producto B", "precio": 200},
            {"id": 3, "nombre": "Producto C", "precio": 150},
        ]
    
    def validar_datos():
        """Valida que los datos tengan el formato correcto"""
        logger.info("Validando integridad de los datos...")
        time.sleep(0.3)
        # En este ejemplo, la validación siempre pasa
        logger.info("Validación exitosa - todos los campos presentes")
        return True
    
    def transformar_datos():
        """Aplica transformaciones a los datos"""
        logger.info("Aplicando transformaciones...")
        time.sleep(0.4)
        estado['datos_procesados'] = 3
        logger.info(f"Transformados {estado['datos_procesados']} registros")
        return True
    
    def guardar_en_bd():
        """Simula guardado en base de datos"""
        logger.info("Guardando en base de datos...")
        time.sleep(0.5)
        
        # Simular éxito aleatorio (80% de probabilidad)
        if random.random() < 0.2:
            raise ConnectionError("Error de conexión a la base de datos")
        
        logger.info(f"Guardados {estado['datos_procesados']} registros exitosamente")
        return True
    
    def enviar_notificacion():
        """Envía notificación de finalización"""
        logger.info("Enviando notificación...")
        time.sleep(0.2)
        logger.info("Notificación enviada exitosamente")
        return True
    
    # Crear pipeline con todos los pasos
    pasos = {
        'extraccion': extraer_datos_api,
        'validacion': validar_datos,
        'transformacion': transformar_datos,
        'guardado': guardar_en_bd,
        'notificacion': enviar_notificacion
    }
    
    pipeline = PipelineAvanzado(
        max_retries=3,
        retry_delay=1,
        enable_circuit_breaker=True
    )
    
    try:
        pipeline.ejecutar(pasos)
        print("\n✓ Pipeline completo ejecutado exitosamente!")
    except PipelineError as e:
        print(f"\n✗ Pipeline falló: {e.mensaje}")


def main():
    """Ejecuta todos los ejemplos avanzados"""
    print("\n")
    print("╔" + "="*68 + "╗")
    print("║" + " "*14 + "EJEMPLOS AVANZADOS DE PIPELINE" + " "*24 + "║")
    print("╚" + "="*68 + "╝")
    
    ejemplos = [
        ("Pipeline Exitoso", ejemplo_1_pipeline_exitoso),
        ("Retry con Fallo Transitorio", ejemplo_2_retry_con_fallo_transitorio),
        ("Fallo Permanente", ejemplo_3_fallo_permanente),
        ("Backoff Exponencial", ejemplo_4_backoff_exponencial),
        ("Circuit Breaker", ejemplo_5_circuit_breaker),
        ("Pipeline Completo", ejemplo_6_pipeline_completo_robusto),
    ]
    
    try:
        for i, (nombre, funcion) in enumerate(ejemplos, 1):
            if i > 1:
                input(f"\nPresiona Enter para continuar con '{nombre}'...")
            funcion()
        
        print("\n" + "="*70)
        print("Todos los ejemplos avanzados completados")
        print("="*70 + "\n")
        
    except KeyboardInterrupt:
        print("\n\nEjecución interrumpida por el usuario")


if __name__ == "__main__":
    main()
