@echo off
cd /d "D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\bin"
python clm_qnight_runner.py --gpu-mode low --skip-qsleep --qsleep-max 0 >> "D:\0. TRIEN\1. DATA\DATA\5. VIBE APP\1. APP\21. ToolQ\qsleep\ledger\qnight_resident.log" 2>&1
