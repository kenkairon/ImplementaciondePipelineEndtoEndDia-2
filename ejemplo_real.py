"""
Ejemplo Real: Pipeline ETL con API Externa
Caso de uso realista: Extraer datos de una API, transformarlos y cargarlos en una base de datos
"""

import sys
import os
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pipeline import PipelineAvanzado, PipelineError, ErrorType
import logging
import time
import random
from typing import List, Dict, Any
from datetime import datetime

# Configurar logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class APIExterna:
    """Simula una API externa con comportamiento realista"""
    
    def __init__(self, tasa_fallo: float = 0.2):
        self.tasa_fallo = tasa_fallo
        self.llamadas_realizadas = 0
        self.datos_usuarios = [
            {"id": 1, "nombre": "Juan Pérez", "email": "juan@email.com", "edad": 28},
            {"id": 2, "nombre": "María García", "email": "maria@email.com", "edad": 34},
            {"id": 3, "nombre": "Pedro López", "email": "pedro@email.com", "edad": 45},
            {"id": 4, "nombre": "Ana Martínez", "email": "ana@email.com", "edad": 29},
            {"id": 5, "nombre": "Carlos Rodríguez", "email": "carlos@email.com", "edad": 38},
        ]
    
    def obtener_usuarios(self) -> List[Dict[str, Any]]:
        """Simula obtención de usuarios con posibles fallos"""
        self.llamadas_realizadas += 1
        
        # Simular latencia de red
        time.sleep(random.uniform(0.1, 0.5))
        
        # Simular fallos aleatorios
        if random.random() < self.tasa_fallo:
            tipo_error = random.choice(['timeout', 'rate_limit', 'server_error'])
            
            if tipo_error == 'timeout':
                raise ConnectionError("Timeout al conectar con la API")
            elif tipo_error == 'rate_limit':
                raise Exception("Rate limit excedido - 429 Too Many Requests")
            else:
                raise Exception("Error interno del servidor - 500")
        
        logger.info(f"API respondió exitosamente (llamada #{self.llamadas_realizadas})")
        return self.datos_usuarios.copy()


class BaseDatos:
    """Simula una base de datos con posibles fallos de conexión"""
    
    def __init__(self, tasa_fallo: float = 0.1):
        self.tasa_fallo = tasa_fallo
        self.datos_almacenados = []
        self.transacciones = 0
    
    def guardar_registros(self, registros: List[Dict[str, Any]]) -> bool:
        """Simula guardado en base de datos"""
        time.sleep(random.uniform(0.2, 0.4))
        
        # Simular fallos de conexión
        if random.random() < self.tasa_fallo:
            raise ConnectionError("Error de conexión a la base de datos")
        
        self.datos_almacenados.extend(registros)
        self.transacciones += 1
        logger.info(f"Guardados {len(registros)} registros (transacción #{self.transacciones})")
        return True
    
    def obtener_estadisticas(self) -> Dict[str, Any]:
        """Retorna estadísticas de la base de datos"""
        return {
            'total_registros': len(self.datos_almacenados),
            'transacciones': self.transacciones,
            'registros_por_transaccion': len(self.datos_almacenados) / max(self.transacciones, 1)
        }


class ValidadorDatos:
    """Valida y limpia los datos"""
    
    @staticmethod
    def validar_usuario(usuario: Dict[str, Any]) -> bool:
        """Valida que un usuario tenga todos los campos requeridos"""
        campos_requeridos = ['id', 'nombre', 'email', 'edad']
        
        for campo in campos_requeridos:
            if campo not in usuario:
                raise ValueError(f"Campo requerido '{campo}' faltante")
        
        # Validar email
        if '@' not in usuario['email']:
            raise ValueError(f"Email inválido: {usuario['email']}")
        
        # Validar edad
        if not isinstance(usuario['edad'], int) or usuario['edad'] < 0:
            raise ValueError(f"Edad inválida: {usuario['edad']}")
        
        return True
    
    @staticmethod
    def limpiar_datos(usuarios: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Limpia y normaliza los datos"""
        usuarios_limpios = []
        
        for usuario in usuarios:
            usuario_limpio = {
                'id': usuario['id'],
                'nombre': usuario['nombre'].strip().title(),
                'email': usuario['email'].strip().lower(),
                'edad': usuario['edad'],
                'fecha_procesamiento': datetime.now().isoformat()
            }
            usuarios_limpios.append(usuario_limpio)
        
        return usuarios_limpios


class PipelineETL:
    """Pipeline ETL completo con manejo robusto de errores"""
    
    def __init__(self):
        self.api = APIExterna(tasa_fallo=0.3)
        self.bd = BaseDatos(tasa_fallo=0.15)
        self.validador = ValidadorDatos()
        self.datos_extraidos = []
        self.datos_transformados = []
        
        self.pipeline = PipelineAvanzado(
            max_retries=3,
            retry_delay=1.5,
            enable_circuit_breaker=True
        )
    
    def extraer(self):
        """Extrae datos de la API externa"""
        logger.info("Iniciando extracción de datos...")
        
        try:
            self.datos_extraidos = self.api.obtener_usuarios()
            logger.info(f"Extraídos {len(self.datos_extraidos)} registros")
            return self.datos_extraidos
        except Exception as e:
            logger.error(f"Error en extracción: {e}")
            raise
    
    def transformar(self):
        """Transforma y valida los datos"""
        logger.info("Iniciando transformación de datos...")
        
        if not self.datos_extraidos:
            raise ValueError("No hay datos para transformar")
        
        # Validar cada registro
        registros_validos = 0
        registros_invalidos = 0
        
        for usuario in self.datos_extraidos:
            try:
                self.validador.validar_usuario(usuario)
                registros_validos += 1
            except ValueError as e:
                logger.warning(f"Usuario inválido (ID: {usuario.get('id', 'N/A')}): {e}")
                registros_invalidos += 1
        
        if registros_invalidos > 0:
            logger.warning(f"Se encontraron {registros_invalidos} registros inválidos")
        
        if registros_validos == 0:
            raise ValueError("No hay registros válidos para procesar")
        
        # Limpiar y transformar datos
        self.datos_transformados = self.validador.limpiar_datos(self.datos_extraidos)
        
        logger.info(f"Transformados {len(self.datos_transformados)} registros")
        logger.info(f"Válidos: {registros_validos}, Inválidos: {registros_invalidos}")
        
        return self.datos_transformados
    
    def cargar(self):
        """Carga los datos en la base de datos"""
        logger.info("Iniciando carga de datos...")
        
        if not self.datos_transformados:
            raise ValueError("No hay datos transformados para cargar")
        
        # Dividir en lotes para mayor eficiencia
        tamanio_lote = 2
        total_registros = len(self.datos_transformados)
        
        for i in range(0, total_registros, tamanio_lote):
            lote = self.datos_transformados[i:i + tamanio_lote]
            logger.info(f"Cargando lote {i//tamanio_lote + 1} ({len(lote)} registros)")
            
            try:
                self.bd.guardar_registros(lote)
            except Exception as e:
                logger.error(f"Error al guardar lote: {e}")
                raise
        
        logger.info(f"Carga completada - {total_registros} registros guardados")
        return True
    
    def verificar_integridad(self):
        """Verifica la integridad de los datos cargados"""
        logger.info("Verificando integridad de datos...")
        
        stats = self.bd.obtener_estadisticas()
        
        if stats['total_registros'] != len(self.datos_transformados):
            raise Exception(
                f"Error de integridad: Esperados {len(self.datos_transformados)} registros, "
                f"encontrados {stats['total_registros']}"
            )
        
        logger.info("✓ Verificación de integridad exitosa")
        logger.info(f"  Total registros: {stats['total_registros']}")
        logger.info(f"  Transacciones: {stats['transacciones']}")
        logger.info(f"  Promedio por transacción: {stats['registros_por_transaccion']:.2f}")
        
        return True
    
    def ejecutar(self):
        """Ejecuta el pipeline ETL completo"""
        print("\n" + "="*70)
        print("PIPELINE ETL - EXTRACCIÓN, TRANSFORMACIÓN Y CARGA")
        print("="*70 + "\n")
        
        pasos = {
            'extraccion': self.extraer,
            'transformacion': self.transformar,
            'carga': self.cargar,
            'verificacion': self.verificar_integridad
        }
        
        inicio_total = time.time()
        
        try:
            self.pipeline.ejecutar(pasos)
            
            duracion_total = time.time() - inicio_total
            
            print("\n" + "="*70)
            print("✓ PIPELINE ETL COMPLETADO EXITOSAMENTE")
            print("="*70)
            print(f"\nTiempo total de ejecución: {duracion_total:.2f}s")
            print(f"Registros procesados: {len(self.datos_transformados)}")
            print(f"Llamadas a la API: {self.api.llamadas_realizadas}")
            print(f"Transacciones en BD: {self.bd.transacciones}")
            print("="*70 + "\n")
            
            return True
            
        except PipelineError as e:
            duracion_total = time.time() - inicio_total
            
            print("\n" + "="*70)
            print("✗ PIPELINE ETL FALLÓ")
            print("="*70)
            print(f"\nPaso fallido: {e.paso}")
            print(f"Tipo de error: {e.error_type.value}")
            print(f"Mensaje: {e.mensaje}")
            print(f"Tiempo hasta fallo: {duracion_total:.2f}s")
            print("="*70 + "\n")
            
            return False


def ejemplo_etl_exitoso():
    """Ejecuta un pipeline ETL exitoso"""
    print("\n" + "="*70)
    print("EJEMPLO 1: Pipeline ETL Exitoso")
    print("="*70 + "\n")
    
    # Configurar tasas de fallo bajas para mayor probabilidad de éxito
    pipeline_etl = PipelineETL()
    pipeline_etl.api.tasa_fallo = 0.1  # 10% de fallo
    pipeline_etl.bd.tasa_fallo = 0.05  # 5% de fallo
    
    pipeline_etl.ejecutar()


def ejemplo_etl_con_reintentos():
    """Ejecuta un pipeline ETL que requiere reintentos"""
    print("\n" + "="*70)
    print("EJEMPLO 2: Pipeline ETL con Reintentos")
    print("="*70 + "\n")
    
    # Configurar tasas de fallo más altas
    pipeline_etl = PipelineETL()
    pipeline_etl.api.tasa_fallo = 0.5  # 50% de fallo
    pipeline_etl.bd.tasa_fallo = 0.3   # 30% de fallo
    
    print("Este ejemplo tiene tasas de fallo altas (API: 50%, BD: 30%)")
    print("Observa cómo el pipeline reintenta automáticamente...\n")
    
    pipeline_etl.ejecutar()


def ejemplo_analisis_metricas():
    """Ejecuta múltiples pipelines y analiza métricas"""
    print("\n" + "="*70)
    print("EJEMPLO 3: Análisis de Métricas de Múltiples Ejecuciones")
    print("="*70 + "\n")
    
    total_ejecuciones = 5
    exitosas = 0
    fallidas = 0
    
    print(f"Ejecutando {total_ejecuciones} pipelines...\n")
    
    for i in range(total_ejecuciones):
        print(f"\n--- Ejecución {i+1}/{total_ejecuciones} ---")
        
        pipeline_etl = PipelineETL()
        pipeline_etl.api.tasa_fallo = 0.3
        pipeline_etl.bd.tasa_fallo = 0.2
        
        if pipeline_etl.ejecutar():
            exitosas += 1
        else:
            fallidas += 1
        
        if i < total_ejecuciones - 1:
            time.sleep(1)
    
    print("\n" + "="*70)
    print("RESUMEN DE EJECUCIONES")
    print("="*70)
    print(f"Total: {total_ejecuciones}")
    print(f"Exitosas: {exitosas} ({exitosas/total_ejecuciones*100:.1f}%)")
    print(f"Fallidas: {fallidas} ({fallidas/total_ejecuciones*100:.1f}%)")
    print("="*70 + "\n")


def main():
    """Ejecuta todos los ejemplos reales"""
    print("\n")
    print("╔" + "="*68 + "╗")
    print("║" + " "*18 + "EJEMPLOS DE CASOS REALES" + " "*26 + "║")
    print("╚" + "="*68 + "╝")
    
    ejemplos = [
        ("Pipeline ETL Exitoso", ejemplo_etl_exitoso),
        ("Pipeline ETL con Reintentos", ejemplo_etl_con_reintentos),
        ("Análisis de Métricas", ejemplo_analisis_metricas),
    ]
    
    try:
        for i, (nombre, funcion) in enumerate(ejemplos, 1):
            if i > 1:
                respuesta = input(f"\n¿Deseas continuar con '{nombre}'? (s/n): ")
                if respuesta.lower() != 's':
                    print("Saltando ejemplo...")
                    continue
            
            funcion()
        
        print("\n" + "="*70)
        print("Ejemplos de casos reales completados")
        print("="*70 + "\n")
        
    except KeyboardInterrupt:
        print("\n\nEjecución interrumpida por el usuario")


if __name__ == "__main__":
    main()
