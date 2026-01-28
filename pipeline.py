"""
Pipeline con Manejo de Errores
Implementación de un pipeline robusto con diferentes estrategias de manejo de errores
"""

import logging
import time
from typing import Dict, Callable, Any, Optional
from datetime import datetime
from enum import Enum

# Configuración de logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


# Pipeline simple básico
pipeline_simple = {
    'paso_1': 'Capturar datos de API',
    'paso_2': 'Validar y limpiar datos',
    'paso_3': 'Guardar en base de datos'
}


class ErrorType(Enum):
    """Tipos de errores que puede manejar el pipeline"""
    TRANSIENT = "transitorio"  # Errores temporales, reintentar
    PERMANENT = "permanente"   # Errores permanentes, abortar
    VALIDATION = "validacion"  # Errores de validación, abortar
    TIMEOUT = "timeout"        # Timeout, reintentar con límite


class PipelineError(Exception):
    """Excepción personalizada para errores del pipeline"""
    def __init__(self, mensaje: str, error_type: ErrorType, paso: str):
        self.mensaje = mensaje
        self.error_type = error_type
        self.paso = paso
        super().__init__(self.mensaje)


def ejecutar_pipeline_con_errores(pipeline: Dict[str, str]):
    """
    Versión básica: Ejecuta el pipeline con manejo simple de errores
    
    Args:
        pipeline: Diccionario con los pasos del pipeline
    """
    logger.info("Iniciando ejecución del pipeline")
    
    for paso, descripcion in pipeline.items():
        try:
            logger.info(f"Ejecutando {paso}: {descripcion}")
            
            # Simular ejecución de cada paso
            time.sleep(0.5)
            
            # Simular error en paso_2
            if paso == 'paso_2':
                raise ValueError("Error de validación en los datos")
                
            logger.info(f"✓ {paso} completado exitosamente")
            
        except Exception as e:
            logger.error(f"✗ Error en {paso}: {e}")
            logger.warning("El pipeline continuará con el siguiente paso...")
            # Aquí iría lógica de recovery
    
    logger.info("Pipeline finalizado")


class PipelineAvanzado:
    """
    Pipeline avanzado con manejo robusto de errores, retry y circuit breaker
    """
    
    def __init__(
        self,
        max_retries: int = 3,
        retry_delay: float = 1.0,
        timeout: int = 30,
        enable_circuit_breaker: bool = True
    ):
        self.max_retries = max_retries
        self.retry_delay = retry_delay
        self.timeout = timeout
        self.enable_circuit_breaker = enable_circuit_breaker
        self.circuit_breaker_threshold = 5
        self.circuit_breaker_failures = 0
        self.circuit_open = False
        self.metricas = {
            'total_pasos': 0,
            'pasos_exitosos': 0,
            'pasos_fallidos': 0,
            'reintentos_totales': 0
        }
    
    def _calcular_backoff(self, intento: int) -> float:
        """Calcula el tiempo de espera con backoff exponencial"""
        return self.retry_delay * (2 ** intento)
    
    def _verificar_circuit_breaker(self):
        """Verifica si el circuit breaker está abierto"""
        if self.circuit_open:
            logger.error("Circuit breaker ABIERTO - Pipeline detenido")
            raise PipelineError(
                "Circuit breaker abierto, demasiados fallos",
                ErrorType.PERMANENT,
                "circuit_breaker"
            )
    
    def _actualizar_circuit_breaker(self, exitoso: bool):
        """Actualiza el estado del circuit breaker"""
        if not self.enable_circuit_breaker:
            return
            
        if exitoso:
            self.circuit_breaker_failures = 0
        else:
            self.circuit_breaker_failures += 1
            
        if self.circuit_breaker_failures >= self.circuit_breaker_threshold:
            self.circuit_open = True
            logger.critical("Circuit breaker ABIERTO por exceso de fallos")
    
    def ejecutar_paso_con_retry(
        self,
        paso: str,
        funcion: Callable,
        error_type: ErrorType = ErrorType.TRANSIENT
    ) -> Any:
        """
        Ejecuta un paso con lógica de retry
        
        Args:
            paso: Nombre del paso
            funcion: Función a ejecutar
            error_type: Tipo de error esperado
            
        Returns:
            Resultado de la función
        """
        self._verificar_circuit_breaker()
        
        for intento in range(self.max_retries + 1):
            try:
                logger.info(f"Ejecutando {paso} (intento {intento + 1}/{self.max_retries + 1})")
                
                inicio = time.time()
                resultado = funcion()
                duracion = time.time() - inicio
                
                logger.info(f"✓ {paso} completado en {duracion:.2f}s")
                self.metricas['pasos_exitosos'] += 1
                self._actualizar_circuit_breaker(exitoso=True)
                
                return resultado
                
            except Exception as e:
                self.metricas['reintentos_totales'] += 1
                
                # Determinar si debemos reintentar
                es_ultimo_intento = intento >= self.max_retries
                error_recuperable = error_type in [ErrorType.TRANSIENT, ErrorType.TIMEOUT]
                
                if es_ultimo_intento or not error_recuperable:
                    logger.error(f"✗ {paso} FALLÓ definitivamente: {e}")
                    self.metricas['pasos_fallidos'] += 1
                    self._actualizar_circuit_breaker(exitoso=False)
                    raise PipelineError(str(e), error_type, paso)
                
                # Calcular tiempo de espera con backoff exponencial
                tiempo_espera = self._calcular_backoff(intento)
                logger.warning(
                    f"⚠ {paso} falló (intento {intento + 1}): {e}. "
                    f"Reintentando en {tiempo_espera:.1f}s..."
                )
                time.sleep(tiempo_espera)
        
        raise PipelineError(
            f"Máximo de reintentos alcanzado para {paso}",
            error_type,
            paso
        )
    
    def ejecutar(self, pasos: Optional[Dict[str, Callable]] = None):
        """
        Ejecuta el pipeline completo
        
        Args:
            pasos: Diccionario de pasos a ejecutar (nombre -> función)
        """
        if pasos is None:
            pasos = self._obtener_pasos_por_defecto()
        
        logger.info("="*60)
        logger.info("INICIANDO PIPELINE AVANZADO")
        logger.info("="*60)
        
        inicio_pipeline = time.time()
        
        try:
            for nombre_paso, funcion_paso in pasos.items():
                self.metricas['total_pasos'] += 1
                self.ejecutar_paso_con_retry(
                    nombre_paso,
                    funcion_paso,
                    error_type=ErrorType.TRANSIENT
                )
            
            duracion_total = time.time() - inicio_pipeline
            logger.info("="*60)
            logger.info(f"✓ PIPELINE COMPLETADO en {duracion_total:.2f}s")
            self._mostrar_metricas()
            logger.info("="*60)
            
        except PipelineError as e:
            duracion_total = time.time() - inicio_pipeline
            logger.error("="*60)
            logger.error(f"✗ PIPELINE FALLÓ en {duracion_total:.2f}s")
            logger.error(f"Paso fallido: {e.paso}")
            logger.error(f"Tipo de error: {e.error_type.value}")
            logger.error(f"Mensaje: {e.mensaje}")
            self._mostrar_metricas()
            logger.error("="*60)
            raise
    
    def _mostrar_metricas(self):
        """Muestra las métricas del pipeline"""
        logger.info("\nMÉTRICAS DEL PIPELINE:")
        logger.info(f"  - Total de pasos: {self.metricas['total_pasos']}")
        logger.info(f"  - Pasos exitosos: {self.metricas['pasos_exitosos']}")
        logger.info(f"  - Pasos fallidos: {self.metricas['pasos_fallidos']}")
        logger.info(f"  - Reintentos totales: {self.metricas['reintentos_totales']}")
        
        if self.metricas['total_pasos'] > 0:
            tasa_exito = (self.metricas['pasos_exitosos'] / self.metricas['total_pasos']) * 100
            logger.info(f"  - Tasa de éxito: {tasa_exito:.1f}%")
    
    def _obtener_pasos_por_defecto(self) -> Dict[str, Callable]:
        """Retorna los pasos por defecto del pipeline"""
        return {
            'capturar_datos': self._simular_captura_datos,
            'validar_datos': self._simular_validacion,
            'guardar_datos': self._simular_guardado
        }
    
    @staticmethod
    def _simular_captura_datos():
        """Simula la captura de datos de una API"""
        time.sleep(0.3)
        logger.debug("Datos capturados de API")
        return {"status": "ok", "data": [1, 2, 3, 4, 5]}
    
    @staticmethod
    def _simular_validacion():
        """Simula la validación de datos"""
        time.sleep(0.2)
        logger.debug("Datos validados correctamente")
        return True
    
    @staticmethod
    def _simular_guardado():
        """Simula el guardado en base de datos"""
        time.sleep(0.4)
        logger.debug("Datos guardados en base de datos")
        return True


if __name__ == "__main__":
    print("\n--- EJECUTANDO PIPELINE BÁSICO ---\n")
    ejecutar_pipeline_con_errores(pipeline_simple)
    
    print("\n\n--- EJECUTANDO PIPELINE AVANZADO ---\n")
    pipeline_avanzado = PipelineAvanzado(
        max_retries=3,
        retry_delay=1,
        timeout=30
    )
    pipeline_avanzado.ejecutar()
