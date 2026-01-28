"""
Ejemplo Básico: Pipeline Simple con Manejo de Errores
Este ejemplo muestra el uso básico del pipeline con try-except simple
"""

import sys
import os
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pipeline import ejecutar_pipeline_con_errores, pipeline_simple
import logging

# Configurar logging para este ejemplo
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def ejemplo_1_pipeline_basico():
    """
    Ejemplo 1: Ejecutar el pipeline básico tal como está definido
    """
    print("\n" + "="*70)
    print("EJEMPLO 1: Pipeline Básico con Error Simulado")
    print("="*70 + "\n")
    
    ejecutar_pipeline_con_errores(pipeline_simple)


def ejemplo_2_pipeline_personalizado():
    """
    Ejemplo 2: Crear un pipeline personalizado
    """
    print("\n" + "="*70)
    print("EJEMPLO 2: Pipeline Personalizado")
    print("="*70 + "\n")
    
    mi_pipeline = {
        'inicio': 'Inicializar sistema',
        'procesamiento': 'Procesar información',
        'finalizacion': 'Finalizar y limpiar recursos'
    }
    
    ejecutar_pipeline_con_errores(mi_pipeline)


def ejemplo_3_manejo_manual_errores():
    """
    Ejemplo 3: Implementación manual de manejo de errores
    """
    print("\n" + "="*70)
    print("EJEMPLO 3: Manejo Manual de Errores con Diferentes Estrategias")
    print("="*70 + "\n")
    
    pipeline = {
        'validar_entrada': 'Validar datos de entrada',
        'transformar': 'Transformar datos',
        'guardar': 'Persistir resultados'
    }
    
    errores_encontrados = []
    pasos_exitosos = []
    
    for paso, descripcion in pipeline.items():
        try:
            logger.info(f"Ejecutando {paso}: {descripcion}")
            
            # Simular diferentes tipos de errores
            if paso == 'validar_entrada':
                # Este paso es exitoso
                pasos_exitosos.append(paso)
                logger.info(f"✓ {paso} completado")
                
            elif paso == 'transformar':
                # Este paso falla con un error de validación
                raise ValueError("Formato de datos incorrecto")
                
            elif paso == 'guardar':
                # Este paso no se ejecutará debido al error anterior
                pasos_exitosos.append(paso)
                logger.info(f"✓ {paso} completado")
                
        except ValueError as e:
            # Error de validación - no reintentar
            logger.error(f"✗ Error de validación en {paso}: {e}")
            errores_encontrados.append({
                'paso': paso,
                'error': str(e),
                'tipo': 'validacion',
                'accion': 'abortar'
            })
            logger.warning("Abortando pipeline debido a error de validación")
            break
            
        except ConnectionError as e:
            # Error de conexión - podríamos reintentar
            logger.error(f"✗ Error de conexión en {paso}: {e}")
            errores_encontrados.append({
                'paso': paso,
                'error': str(e),
                'tipo': 'conexion',
                'accion': 'reintentar'
            })
            logger.info("Este tipo de error podría reintentarse...")
            
        except Exception as e:
            # Error genérico
            logger.error(f"✗ Error inesperado en {paso}: {e}")
            errores_encontrados.append({
                'paso': paso,
                'error': str(e),
                'tipo': 'desconocido',
                'accion': 'registrar y continuar'
            })
    
    # Resumen de ejecución
    print("\n" + "-"*70)
    print("RESUMEN DE EJECUCIÓN:")
    print(f"  Pasos exitosos: {len(pasos_exitosos)}")
    print(f"  Errores encontrados: {len(errores_encontrados)}")
    
    if errores_encontrados:
        print("\nDETALLE DE ERRORES:")
        for i, error in enumerate(errores_encontrados, 1):
            print(f"  {i}. Paso: {error['paso']}")
            print(f"     Tipo: {error['tipo']}")
            print(f"     Error: {error['error']}")
            print(f"     Acción: {error['accion']}")
    print("-"*70)


def ejemplo_4_logging_detallado():
    """
    Ejemplo 4: Implementación con logging detallado
    """
    print("\n" + "="*70)
    print("EJEMPLO 4: Pipeline con Logging Detallado")
    print("="*70 + "\n")
    
    import time
    
    pipeline = {
        'extraer': 'Extraer datos desde fuente',
        'transformar': 'Aplicar transformaciones',
        'cargar': 'Cargar datos en destino'
    }
    
    for paso, descripcion in pipeline.items():
        inicio = time.time()
        
        try:
            logger.info(f"Iniciando {paso}")
            logger.debug(f"Descripción: {descripcion}")
            
            # Simular procesamiento
            time.sleep(0.5)
            
            duracion = time.time() - inicio
            logger.info(f"✓ {paso} completado en {duracion:.2f} segundos")
            
        except Exception as e:
            duracion = time.time() - inicio
            logger.error(f"✗ {paso} falló después de {duracion:.2f} segundos")
            logger.exception(f"Detalles del error: {e}")


def main():
    """Ejecuta todos los ejemplos básicos"""
    print("\n")
    print("╔" + "="*68 + "╗")
    print("║" + " "*15 + "EJEMPLOS BÁSICOS DE PIPELINE" + " "*25 + "║")
    print("╚" + "="*68 + "╝")
    
    try:
        ejemplo_1_pipeline_basico()
        input("\nPresiona Enter para continuar al siguiente ejemplo...")
        
        ejemplo_2_pipeline_personalizado()
        input("\nPresiona Enter para continuar al siguiente ejemplo...")
        
        ejemplo_3_manejo_manual_errores()
        input("\nPresiona Enter para continuar al siguiente ejemplo...")
        
        ejemplo_4_logging_detallado()
        
        print("\n" + "="*70)
        print("Todos los ejemplos básicos completados")
        print("="*70 + "\n")
        
    except KeyboardInterrupt:
        print("\n\nEjecución interrumpida por el usuario")


if __name__ == "__main__":
    main()
