#!/usr/bin/env python3
"""
Pipeline Orquestador Principal
Coordina la ejecución de todos los componentes de manera desacoplada
"""

import os
import sys
import subprocess
import shutil
import json
from pathlib import Path
from datetime import datetime
from typing import Dict, Optional
import time

class CadastralPipeline:
    def __init__(self, config_file: Optional[Path] = None):
        """
        Inicializa el pipeline orquestador
        
        Args:
            config_file: Archivo de configuración JSON (opcional)
        """
        # Cargar configuración
        self.config = self.load_config(config_file)
        
        # Directorios
        self.downloads_dir = Path(self.config['directories']['downloads'])
        self.temp_dir = Path(self.config['directories']['temp'])
        self.cache_dir = Path(self.config['directories']['cache'])
        self.batches_dir = Path(self.config['directories']['batches'])
        self.archive_dir = Path(self.config['directories']['archive'])
        
        # Crear directorios si no existen
        for dir_path in [self.downloads_dir, self.temp_dir, self.cache_dir, 
                         self.batches_dir, self.archive_dir]:
            dir_path.mkdir(exist_ok=True, parents=True)
        
        # Scripts
        self.scripts = {
            'downloader': Path(self.config['scripts']['downloader']),
            'change_detector': Path(self.config['scripts']['change_detector']),
            'gdb_processor': Path(self.config['scripts']['gdb_processor']),
            'supabase_updater': Path(self.config['scripts']['supabase_updater'])
        }
        
        # Estado del pipeline
        self.state = {
            'start_time': None,
            'current_step': None,
            'steps_completed': [],
            'errors': []
        }
    
    def load_config(self, config_file: Optional[Path]) -> Dict:
        """
        Carga la configuración del pipeline
        
        Args:
            config_file: Archivo de configuración
            
        Returns:
            Dict con la configuración
        """
        # Configuración por defecto
        default_config = {
            'directories': {
                'downloads': './downloads',
                'temp': './temp_processing',
                'cache': './cache',
                'batches': './change_batches',
                'archive': './archive'
            },
            'scripts': {
                'downloader': 'florida_cadastral_auto_downloader.py',
                'change_detector': 'change_detector.py',
                'gdb_processor': 'gdb_processor.py',
                'supabase_updater': 'supabase_updater.py'
            },
            'supabase': {
                'url': os.getenv('SUPABASE_URL', ''),
                'key': os.getenv('SUPABASE_ANON_KEY', ''),
                'table': 'florida_parcels'
            },
            'processing': {
                'chunk_size': 25000,
                'batch_size': 1000,
                'num_workers': 4
            }
        }
        
        # Cargar configuración personalizada si existe
        if config_file and config_file.exists():
            with open(config_file, 'r') as f:
                custom_config = json.load(f)
            
            # Merge con configuración por defecto
            for key, value in custom_config.items():
                if isinstance(value, dict):
                    default_config[key].update(value)
                else:
                    default_config[key] = value
        
        return default_config
    
    def check_script_exists(self, script_name: str) -> bool:
        """
        Verifica si un script existe
        
        Args:
            script_name: Nombre del script
            
        Returns:
            True si existe, False si no
        """
        script_path = self.scripts.get(script_name)
        if script_path and script_path.exists():
            return True
        
        print(f"❌ Script no encontrado: {script_path}")
        return False
    
    def run_script(self, script_name: str, args: list = None, 
                  check_output: bool = False) -> Dict:
        """
        Ejecuta un script y captura su salida
        
        Args:
            script_name: Nombre del script a ejecutar
            args: Lista de argumentos para el script
            check_output: Si True, captura y retorna la salida
            
        Returns:
            Dict con el resultado de la ejecución
        """
        script_path = self.scripts[script_name]
        
        if not script_path.exists():
            return {
                'success': False,
                'error': f"Script no encontrado: {script_path}"
            }
        
        # Construir comando
        cmd = [sys.executable, str(script_path)]
        if args:
            cmd.extend(args)
        
        print(f"\n🔄 Ejecutando: {script_name}")
        print(f"   Comando: {' '.join(cmd[:3])}...")
        
        try:
            if check_output:
                # Capturar salida
                result = subprocess.run(
                    cmd,
                    capture_output=True,
                    text=True,
                    check=False
                )
                
                return {
                    'success': result.returncode == 0,
                    'stdout': result.stdout,
                    'stderr': result.stderr,
                    'returncode': result.returncode
                }
            else:
                # Mostrar salida en tiempo real
                result = subprocess.run(cmd, check=False)
                
                return {
                    'success': result.returncode == 0,
                    'returncode': result.returncode
                }
                
        except Exception as e:
            return {
                'success': False,
                'error': str(e)
            }
    
    def step_download(self) -> bool:
        """
        Paso 1: Descargar el archivo cadastral
        
        Returns:
            True si exitoso, False si falla
        """
        print("\n" + "="*70)
        print("📥 PASO 1: DESCARGA DEL ARCHIVO CADASTRAL")
        print("="*70)
        
        # Verificar si ya existe el archivo
        zip_path = self.downloads_dir / "Cadastral_Statewide.zip"
        
        if zip_path.exists():
            size_gb = zip_path.stat().st_size / (1024**3)
            if size_gb > 7.5:  # Probablemente completo
                print(f"✅ Archivo ya descargado: {size_gb:.2f} GB")
                print("   Saltando descarga...")
                return True
        
        # Ejecutar descargador
        result = self.run_script('downloader')
        
        if result['success']:
            print("✅ Descarga completada")
            return True
        else:
            print(f"❌ Error en descarga: {result.get('error', 'Código: ' + str(result.get('returncode')))}")
            return False
    
    def step_extract_gdb(self) -> bool:
        """
        Paso 2: Extraer el GDB del archivo ZIP
        
        Returns:
            True si exitoso, False si falla
        """
        print("\n" + "="*70)
        print("📦 PASO 2: EXTRACCIÓN DEL GDB")
        print("="*70)
        
        zip_path = self.downloads_dir / "Cadastral_Statewide.zip"
        gdb_path = self.temp_dir / "Cadastral_Statewide.gdb"
        
        # Verificar si ya está extraído
        if gdb_path.exists():
            print(f"✅ GDB ya extraído: {gdb_path}")
            return True
        
        if not zip_path.exists():
            print("❌ No se encontró el archivo ZIP")
            return False
        
        print(f"📂 Extrayendo {zip_path.name}...")
        
        try:
            import zipfile
            with zipfile.ZipFile(zip_path, 'r') as zf:
                zf.extractall(self.temp_dir)
            
            print("✅ Extracción completada")
            return True
            
        except Exception as e:
            print(f"❌ Error extrayendo: {e}")
            return False
    
    def step_detect_changes(self) -> bool:
        """
        Paso 3: Detectar cambios entre versiones
        
        Returns:
            True si hay cambios, False si no hay o si falla
        """
        print("\n" + "="*70)
        print("🔍 PASO 3: DETECCIÓN DE CAMBIOS")
        print("="*70)
        
        # Rutas de los GDB
        new_gdb = self.temp_dir / "Cadastral_Statewide.gdb"
        old_gdb = self.archive_dir / "Cadastral_Statewide_previous.gdb"
        
        if not new_gdb.exists():
            print("❌ No se encontró el GDB nuevo")
            return False
        
        # Argumentos para el detector
        args = [
            '--new-gdb', str(new_gdb),
            '--output-dir', str(self.batches_dir),
            '--cache-dir', str(self.cache_dir)
        ]
        
        # Si existe GDB anterior, agregarlo
        if old_gdb.exists():
            args.extend(['--old-gdb', str(old_gdb)])
            print(f"📊 Comparando con versión anterior: {old_gdb.name}")
        else:
            print("ℹ️  Primera ejecución (no hay versión anterior)")
        
        # Ejecutar detector de cambios
        result = self.run_script('change_detector', args)
        
        if result['success']:
            # Verificar si hay cambios
            manifest_file = self.batches_dir / 'changes_manifest.json'
            if manifest_file.exists():
                with open(manifest_file, 'r') as f:
                    manifest = json.load(f)
                
                total_changes = (manifest['statistics']['added'] + 
                               manifest['statistics']['modified'])
                
                if total_changes > 0:
                    print(f"✅ Cambios detectados: {total_changes:,} registros")
                    return True
                else:
                    print("ℹ️  No hay cambios para procesar")
                    return False
            else:
                print("❌ No se generó el manifiesto de cambios")
                return False
        else:
            print(f"❌ Error detectando cambios")
            return False
    
    def step_process_changes(self) -> bool:
        """
        Paso 4: Procesar los batches de cambios (opcional)
        
        Returns:
            True si exitoso, False si falla
        """
        print("\n" + "="*70)
        print("⚙️ PASO 4: PROCESAMIENTO DE CAMBIOS")
        print("="*70)
        
        # Verificar si el script de procesamiento existe
        if not self.check_script_exists('gdb_processor'):
            print("⚠️  Script de procesamiento no encontrado, saltando...")
            return True  # No es crítico
        
        # Argumentos para el procesador
        args = [
            '--input-dir', str(self.batches_dir),
            '--output-dir', str(self.batches_dir),
            '--num-workers', str(self.config['processing']['num_workers'])
        ]
        
        # Ejecutar procesador
        result = self.run_script('gdb_processor', args)
        
        if result['success']:
            print("✅ Procesamiento completado")
            return True
        else:
            print(f"⚠️  Advertencia en procesamiento: continuando...")
            return True  # No es crítico
    
    def step_update_supabase(self) -> bool:
        """
        Paso 5: Actualizar Supabase con los cambios
        
        Returns:
            True si exitoso, False si falla
        """
        print("\n" + "="*70)
        print("📤 PASO 5: ACTUALIZACIÓN DE SUPABASE")
        print("="*70)
        
        # Verificar credenciales
        if not self.config['supabase']['url'] or not self.config['supabase']['key']:
            print("❌ Credenciales de Supabase no configuradas")
            return False
        
        # Argumentos para el actualizador
        args = [
            '--supabase-url', self.config['supabase']['url'],
            '--supabase-key', self.config['supabase']['key'],
            '--batches-dir', str(self.batches_dir),
            '--table-name', self.config['supabase']['table']
        ]
        
        # Ejecutar actualizador
        result = self.run_script('supabase_updater', args)
        
        if result['success']:
            print("✅ Actualización completada")
            return True
        else:
            print(f"❌ Error actualizando Supabase")
            return False
    
    def step_archive(self) -> bool:
        """
        Paso 6: Archivar el GDB actual para próxima comparación
        
        Returns:
            True si exitoso, False si falla
        """
        print("\n" + "="*70)
        print("📁 PASO 6: ARCHIVANDO PARA PRÓXIMA EJECUCIÓN")
        print("="*70)
        
        current_gdb = self.temp_dir / "Cadastral_Statewide.gdb"
        archive_gdb = self.archive_dir / "Cadastral_Statewide_previous.gdb"
        
        if not current_gdb.exists():
            print("⚠️  No hay GDB para archivar")
            return True
        
        try:
            # Eliminar archivo anterior si existe
            if archive_gdb.exists():
                print(f"🗑️  Eliminando archivo anterior...")
                shutil.rmtree(archive_gdb)
            
            # Mover actual a archivo
            print(f"📦 Archivando GDB actual...")
            shutil.move(str(current_gdb), str(archive_gdb))
            
            print("✅ Archivado completado")
            return True
            
        except Exception as e:
            print(f"⚠️  Error archivando: {e}")
            return True  # No es crítico
    
    def cleanup(self, keep_downloads: bool = True, keep_archive: bool = True):
        """
        Limpia archivos temporales
        
        Args:
            keep_downloads: Si True, mantiene los archivos descargados
            keep_archive: Si True, mantiene el archivo GDB anterior
        """
        print("\n🧹 Limpiando archivos temporales...")
        
        # Limpiar directorio temporal
        if self.temp_dir.exists():
            try:
                shutil.rmtree(self.temp_dir)
                self.temp_dir.mkdir()
                print(f"  ✅ Limpiado: {self.temp_dir}")
            except:
                pass
        
        # Limpiar batches procesados
        if self.batches_dir.exists():
            try:
                shutil.rmtree(self.batches_dir)
                self.batches_dir.mkdir()
                print(f"  ✅ Limpiado: {self.batches_dir}")
            except:
                pass
        
        # Opcionalmente limpiar descargas
        if not keep_downloads and self.downloads_dir.exists():
            try:
                shutil.rmtree(self.downloads_dir)
                self.downloads_dir.mkdir()
                print(f"  ✅ Limpiado: {self.downloads_dir}")
            except:
                pass
    
    def run(self, 
            skip_download: bool = False,
            skip_extraction: bool = False,
            skip_update: bool = False,
            cleanup_after: bool = True):
        """
        Ejecuta el pipeline completo
        
        Args:
            skip_download: Si True, omite la descarga
            skip_extraction: Si True, omite la extracción
            skip_update: Si True, omite la actualización de Supabase
            cleanup_after: Si True, limpia archivos temporales al final
        """
        print("\n" + "="*80)
        print("🚀 PIPELINE ORQUESTADOR - FLORIDA CADASTRAL")
        print("="*80)
        print(f"📅 Inicio: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print("="*80)
        
        self.state['start_time'] = time.time()
        success = True
        
        try:
            # Paso 1: Descarga
            if not skip_download:
                self.state['current_step'] = 'download'
                if not self.step_download():
                    raise Exception("Fallo en la descarga")
                self.state['steps_completed'].append('download')
            
            # Paso 2: Extracción
            if not skip_extraction:
                self.state['current_step'] = 'extraction'
                if not self.step_extract_gdb():
                    raise Exception("Fallo en la extracción")
                self.state['steps_completed'].append('extraction')
            
            # Paso 3: Detección de cambios
            self.state['current_step'] = 'change_detection'
            has_changes = self.step_detect_changes()
            self.state['steps_completed'].append('change_detection')
            
            if not has_changes:
                print("\n✅ No hay cambios para procesar")
                return
            
            # Paso 4: Procesamiento (opcional)
            self.state['current_step'] = 'processing'
            self.step_process_changes()
            self.state['steps_completed'].append('processing')
            
            # Paso 5: Actualización de Supabase
            if not skip_update:
                self.state['current_step'] = 'update'
                if not self.step_update_supabase():
                    raise Exception("Fallo en la actualización de Supabase")
                self.state['steps_completed'].append('update')
            
            # Paso 6: Archivar
            self.state['current_step'] = 'archive'
            self.step_archive()
            self.state['steps_completed'].append('archive')
            
        except Exception as e:
            print(f"\n❌ ERROR EN PIPELINE: {e}")
            self.state['errors'].append(str(e))
            success = False
        
        finally:
            # Limpieza
            if cleanup_after:
                self.cleanup()
            
            # Resumen final
            elapsed = time.time() - self.state['start_time']
            
            print("\n" + "="*80)
            if success:
                print("✅ PIPELINE COMPLETADO EXITOSAMENTE")
            else:
                print("❌ PIPELINE COMPLETADO CON ERRORES")
            print("="*80)
            print(f"📊 RESUMEN:")
            print(f"   • Pasos completados: {', '.join(self.state['steps_completed'])}")
            if self.state['errors']:
                print(f"   • Errores: {', '.join(self.state['errors'])}")
            print(f"   • Tiempo total: {elapsed/60:.1f} minutos")
            print(f"📅 Fin: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
            print("="*80)

def main():
    """Función principal"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Pipeline Orquestador de Florida Cadastral')
    parser.add_argument('--config', type=str, help='Archivo de configuración JSON')
    parser.add_argument('--skip-download', action='store_true', help='Omitir descarga')
    parser.add_argument('--skip-extraction', action='store_true', help='Omitir extracción')
    parser.add_argument('--skip-update', action='store_true', help='Omitir actualización de Supabase')
    parser.add_argument('--no-cleanup', action='store_true', help='No limpiar archivos temporales')
    
    args = parser.parse_args()
    
    # Crear pipeline
    config_file = Path(args.config) if args.config else None
    pipeline = CadastralPipeline(config_file)
    
    # Ejecutar
    pipeline.run(
        skip_download=args.skip_download,
        skip_extraction=args.skip_extraction,
        skip_update=args.skip_update,
        cleanup_after=not args.no_cleanup
    )

if __name__ == "__main__":
    main()