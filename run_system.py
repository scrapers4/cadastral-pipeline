#!/usr/bin/env python3
"""
Script de Inicio Rápido del Pipeline
Interfaz simple para ejecutar el pipeline de Florida Cadastral
"""

import os
import sys
import subprocess
from pathlib import Path
from datetime import datetime

def print_header():
    """Imprime el header del programa"""
    print("\n" + "="*70)
    print("🗺️  FLORIDA CADASTRAL - SISTEMA DE ACTUALIZACIÓN")
    print("="*70)
    print(f"📅 {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("="*70)

def check_requirements():
    """Verifica los requisitos básicos"""
    print("\n📋 Verificando requisitos...")
    
    required_scripts = [
        'florida_cadastral_auto_downloader.py',
        'change_detector.py',
        'supabase_updater.py',
        'pipeline_orchestrator.py',
        'pyspark_gdb_processor.py'
    ]
    
    missing = []
    for script in required_scripts:
        if Path(script).exists():
            print(f"  ✅ {script}")
        else:
            print(f"  ❌ {script}")
            missing.append(script)
    
    if missing:
        print("\n❌ Faltan scripts necesarios:")
        for script in missing:
            print(f"   - {script}")
        return False
    
    return True

def check_config():
    """Verifica la configuración"""
    print("\n⚙️ Verificando configuración...")
    
    # Cargar .env si existe
    from dotenv import load_dotenv
    load_dotenv()
    
    supabase_url = os.getenv('SUPABASE_URL', '')
    supabase_key = os.getenv('SUPABASE_ANON_KEY', '')
    
    if supabase_url and supabase_key:
        print(f"  ✅ Supabase URL: {supabase_url[:30]}...")
        print(f"  ✅ Supabase Key: {supabase_key[:10]}...")
        return True
    else:
        print("  ❌ Credenciales de Supabase no configuradas")
        print("\nConfigura las credenciales en un archivo .env:")
        print("SUPABASE_URL=tu_url")
        print("SUPABASE_ANON_KEY=tu_key")
        return False

def show_menu():
    """Muestra el menú principal"""
    print("\n📋 MODOS DE EJECUCIÓN:")
    print("-" * 50)
    print("1. 🚀 Ejecución Completa (descarga + procesamiento + actualización)")
    print("2. 📥 Solo Descarga")
    print("3. 🔍 Solo Detección de Cambios")
    print("4. 📤 Solo Actualización de Supabase")
    print("5. 🔄 Procesar cambios existentes")
    print("6. 📊 Ver estadísticas")
    print("7. 🧹 Limpiar archivos temporales")
    print("8. ❌ Salir")
    print("-" * 50)

def run_full_pipeline():
    """Ejecuta el pipeline completo"""
    print("\n🚀 Ejecutando pipeline completo...")
    
    # Actualizar configuración con credenciales
    update_config_with_env()
    
    cmd = [sys.executable, "pipeline_orchestrator.py", "--config", "pipeline_config.json"]
    
    result = subprocess.run(cmd)
    return result.returncode == 0

def run_download_only():
    """Ejecuta solo la descarga"""
    print("\n📥 Ejecutando solo descarga...")
    
    cmd = [sys.executable, "florida_cadastral_auto_downloader.py"]
    
    result = subprocess.run(cmd)
    return result.returncode == 0

def run_change_detection():
    """Ejecuta solo la detección de cambios"""
    print("\n🔍 Ejecutando detección de cambios...")
    
    new_gdb = Path("./temp_processing/Cadastral_Statewide.gdb")
    old_gdb = Path("./archive/Cadastral_Statewide_previous.gdb")
    
    if not new_gdb.exists():
        print("❌ No se encontró el GDB nuevo. Ejecuta primero la descarga.")
        return False
    
    cmd = [
        sys.executable, "change_detector.py",
        "--new-gdb", str(new_gdb),
        "--output-dir", "./change_batches"
    ]
    
    if old_gdb.exists():
        cmd.extend(["--old-gdb", str(old_gdb)])
    
    result = subprocess.run(cmd)
    return result.returncode == 0

def run_supabase_update():
    """Ejecuta solo la actualización de Supabase"""
    print("\n📤 Ejecutando actualización de Supabase...")
    
    if not check_config():
        return False
    
    batches_dir = Path("./change_batches")
    if not batches_dir.exists() or not any(batches_dir.glob("*.parquet")):
        print("❌ No hay batches para procesar. Ejecuta primero la detección de cambios.")
        return False
    
    cmd = [
        sys.executable, "supabase_updater.py",
        "--batches-dir", str(batches_dir)
    ]
    
    result = subprocess.run(cmd)
    return result.returncode == 0

def show_statistics():
    """Muestra estadísticas del sistema"""
    print("\n📊 ESTADÍSTICAS DEL SISTEMA")
    print("-" * 50)
    
    # Verificar archivos
    downloads = Path("./downloads")
    if downloads.exists():
        zip_file = downloads / "Cadastral_Statewide.zip"
        if zip_file.exists():
            size_gb = zip_file.stat().st_size / (1024**3)
            print(f"📦 Archivo descargado: {size_gb:.2f} GB")
    
    # Verificar GDB
    gdb_path = Path("./temp_processing/Cadastral_Statewide.gdb")
    if gdb_path.exists():
        print(f"✅ GDB extraído: {gdb_path}")
    
    # Verificar batches
    batches_dir = Path("./change_batches")
    if batches_dir.exists():
        parquet_files = list(batches_dir.glob("*.parquet"))
        if parquet_files:
            print(f"📦 Batches de cambios: {len(parquet_files)} archivos")
            
            # Leer manifiesto si existe
            manifest = batches_dir / "changes_manifest.json"
            if manifest.exists():
                import json
                with open(manifest, 'r') as f:
                    data = json.load(f)
                
                print(f"\n📋 Último análisis:")
                print(f"   • Fecha: {data['timestamp']}")
                print(f"   • Agregados: {data['statistics']['added']:,}")
                print(f"   • Modificados: {data['statistics']['modified']:,}")
                print(f"   • Eliminados: {data['statistics']['deleted']:,}")
                print(f"   • Sin cambios: {data['statistics']['unchanged']:,}")
    
    # Verificar archivo anterior
    archive_gdb = Path("./archive/Cadastral_Statewide_previous.gdb")
    if archive_gdb.exists():
        print(f"\n📁 GDB archivado para comparación: {archive_gdb}")

def cleanup_temp_files():
    """Limpia archivos temporales"""
    print("\n🧹 Limpiando archivos temporales...")
    
    import shutil
    
    dirs_to_clean = [
        Path("./temp_processing"),
        Path("./change_batches"),
        Path("./cache")
    ]
    
    for dir_path in dirs_to_clean:
        if dir_path.exists():
            try:
                shutil.rmtree(dir_path)
                dir_path.mkdir()
                print(f"  ✅ Limpiado: {dir_path}")
            except Exception as e:
                print(f"  ❌ Error limpiando {dir_path}: {e}")

def update_config_with_env():
    """Actualiza el archivo de configuración con las variables de entorno"""
    import json
    from dotenv import load_dotenv
    
    load_dotenv()
    
    config_file = Path("pipeline_config.json")
    
    # Leer configuración existente
    if config_file.exists():
        with open(config_file, 'r') as f:
            config = json.load(f)
    else:
        config = {
            "directories": {
                "downloads": "./downloads",
                "temp": "./temp_processing",
                "cache": "./cache",
                "batches": "./change_batches",
                "archive": "./archive"
            },
            "scripts": {
                "downloader": "florida_cadastral_auto_downloader.py",
                "change_detector": "change_detector.py",
                "gdb_processor": "pyspark_gdb_processor.py",
                "supabase_updater": "supabase_updater.py"
            }
        }
    
    # Actualizar con variables de entorno
    config['supabase'] = {
        'url': os.getenv('SUPABASE_URL', ''),
        'key': os.getenv('SUPABASE_ANON_KEY', ''),
        'table': 'florida_parcels'
    }
    
    # Guardar configuración actualizada
    with open(config_file, 'w') as f:
        json.dump(config, f, indent=2)

def main():
    """Función principal"""
    print_header()
    
    # Verificar requisitos
    if not check_requirements():
        print("\n❌ Faltan componentes necesarios")
        sys.exit(1)
    
    # Bucle principal
    while True:
        show_menu()
        
        choice = input("\nSelecciona una opción (1-8): ").strip()
        
        if choice == '1':
            if check_config():
                run_full_pipeline()
            else:
                print("❌ Configura primero las credenciales de Supabase")
        
        elif choice == '2':
            run_download_only()
        
        elif choice == '3':
            run_change_detection()
        
        elif choice == '4':
            run_supabase_update()
        
        elif choice == '5':
            # Procesar cambios existentes
            update_config_with_env()
            cmd = [
                sys.executable, "pipeline_orchestrator.py",
                "--skip-download", "--skip-extraction",
                "--config", "pipeline_config.json"
            ]
            subprocess.run(cmd)
        
        elif choice == '6':
            show_statistics()
        
        elif choice == '7':
            cleanup_temp_files()
        
        elif choice == '8':
            print("\n👋 ¡Hasta luego!")
            break
        
        else:
            print("❌ Opción no válida")
        
        input("\nPresiona Enter para continuar...")

if __name__ == "__main__":
    try:
        # Instalar dotenv si no está disponible
        try:
            from dotenv import load_dotenv
        except ImportError:
            print("📦 Instalando python-dotenv...")
            subprocess.check_call([sys.executable, "-m", "pip", "install", "python-dotenv"])
            from dotenv import load_dotenv
        
        main()
    except KeyboardInterrupt:
        print("\n\n👋 Programa interrumpido")
    except Exception as e:
        print(f"\n❌ Error: {e}")
        import traceback
        traceback.print_exc()