#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
采集服务接口模块
提供6个核心数据采集与同步接口：
1. 数据库表同步
2. API接口同步
3. 文档接口同步
4. 容器日志解析同步
5. Git代码拉取同步
6. 数据库结构保存
"""

import os
import sys
import re
import json
import shutil
from datetime import datetime
from typing import Optional, List, Dict, Any
from functools import wraps

try:
    from fastapi import FastAPI, HTTPException, BackgroundTasks
    from fastapi.middleware.cors import CORSMiddleware
    from pydantic import BaseModel, Field
    import uvicorn
    FASTAPI_AVAILABLE = True
except ImportError:
    FASTAPI_AVAILABLE = False
    print("FastAPI 未安装，部分功能将不可用。请运行: pip install fastapi uvicorn pydantic")
    sys.exit(1)

try:
    import pymysql
except ImportError:
    print("pymysql 未安装，请运行: pip install pymysql")

try:
    import pyodbc
except ImportError:
    print("pyodbc 未安装，请运行: pip install pyodbc")

try:
    import requests
except ImportError:
    print("requests 未安装，请运行: pip install requests")

try:
    import docker
except ImportError:
    print("docker 未安装，请运行: pip install docker")

try:
    import paramiko
except ImportError:
    print("paramiko 未安装，请运行: pip install paramiko")

try:
    from git import Repo
except ImportError:
    print("GitPython 未安装，请运行: pip install GitPython")

try:
    import python_docx
except ImportError:
    print("python-docx 未安装，请运行: pip install python-docx")


# ==================== 数据模型定义 ====================

class DatabaseInfo(BaseModel):
    """数据库连接信息"""
    dbType: Optional[str] = Field(default="mysql", description="数据库类型：mysql 或 dameng")
    host: str = Field(..., description="主机IP")
    port: int = Field(..., description="端口")
    username: str = Field(..., description="用户名")
    password: str = Field(..., description="密码")
    database: str = Field(..., description="数据库名")
    table: str = Field(..., description="表名")
    projectIdField: str = Field(..., description="项目编号对应字段")

class FieldMapping(BaseModel):
    """字段映射"""
    sourceField: str = Field(..., description="源表字段")
    targetField: str = Field(..., description="目标表字段")

class DbTableSyncRequest(BaseModel):
    """数据库表同步请求"""
    projectId: str = Field(..., description="项目编号")
    sourceDb: DatabaseInfo = Field(..., description="源数据库信息")
    targetDb: DatabaseInfo = Field(..., description="目标数据库信息")
    fieldMapping: List[FieldMapping] = Field(..., description="字段映射列表")
    uniqueFields: List[str] = Field(..., description="唯一性约束的字段组合（目标表字段名）")

class DbTableSyncResponse(BaseModel):
    """数据库表同步响应"""
    code: int = Field(..., description="状态码")
    message: str = Field(..., description="成功或失败消息")

class ApiInfo(BaseModel):
    """API信息"""
    url: str = Field(..., description="HTTP请求URL")
    method: str = Field(..., description="请求方法（GET/POST/PUT/DELETE等）")
    headers: Optional[Dict[str, str]] = Field(default=None, description="请求头参数")
    paramsType: Optional[str] = Field(default=None, description="请求参数传递方式（form-data/json）")
    params: Optional[str] = Field(default=None, description="请求参数")

class ApiTargetDatabaseInfo(BaseModel):
    """API接口同步目标数据库信息"""
    dbType: Optional[str] = Field(default="mysql", description="数据库类型：mysql 或 dameng")
    host: str = Field(..., description="目标主机IP")
    port: int = Field(..., description="目标端口")
    username: str = Field(..., description="用户名")
    password: str = Field(..., description="密码")
    database: str = Field(..., description="目标数据库名")
    table: str = Field(..., description="目标表名")
    projectIdField: str = Field(..., description="项目编号对应存储字段")
    dataTypeField: str = Field(..., description="数据类型对应存储字段")
    jsonResponseField: str = Field(..., description="JSON响应对应存储字段")

class ApiSyncRequest(BaseModel):
    """API接口同步请求"""
    projectId: str = Field(..., description="项目编号")
    collectType: int = Field(..., description="采集数据类型：0-代码、1-数据库结构、2-物理拓扑、3-功能、4-日志等")
    apiInfo: ApiInfo = Field(..., description="API信息")
    targetDb: ApiTargetDatabaseInfo = Field(..., description="目标数据库信息")

class ApiSyncResponse(BaseModel):
    """API接口同步响应"""
    code: int = Field(..., description="状态码")
    message: str = Field(..., description="成功或失败消息")

class DocSyncResponse(BaseModel):
    """文档接口同步响应"""
    code: int = Field(..., description="状态码")
    message: str = Field(..., description="成功或失败消息")
    data: Optional[dict] = Field(None, description="章节信息或图片地址列表")

class LogConfig(BaseModel):
    """日志解析配置"""
    level: Optional[str] = Field(default="ERROR", description="日志级别过滤：ERROR / WARN / FATAL")
    multiLine: Optional[bool] = Field(default=True, description="是否合并多行异常堆栈")
    stackTraceLines: Optional[int] = Field(default=50, description="堆栈采集最大行数")
    timePattern: Optional[str] = Field(default="yyyy-MM-dd HH:mm:ss", description="时间戳解析格式")
    charset: Optional[str] = Field(default="UTF-8", description="日志文件字符集")

class ContainerTargetDb(BaseModel):
    """容器日志目标数据库配置"""
    host: str = Field(..., description="目标主机IP")
    port: int = Field(..., description="目标端口")
    username: str = Field(..., description="数据库用户名")
    password: str = Field(..., description="数据库密码")
    database: str = Field(..., description="目标数据库名")
    dbType: str = Field(default="mysql", description="数据库类型：mysql / dameng")
    table: str = Field(..., description="目标表名")
    projectIdField: str = Field(..., description="项目编号对应字段名")
    operationTimeField: str = Field(..., description="操作时间对应字段名")
    errorInfoField: str = Field(..., description="报错信息对应字段名")

class ContainerLogSyncRequest(BaseModel):
    """容器日志解析同步请求"""
    projectId: str = Field(..., description="项目编号")
    containerIp: str = Field(..., description="容器IP地址")
    containerName: str = Field(..., description="容器名称")
    containerAuthType: Optional[str] = Field(default="ssh", description="容器认证类型：dockerApi / ssh")
    sshUsername: Optional[str] = Field(default=None, description="SSH用户名")
    sshPassword: Optional[str] = Field(default=None, description="SSH密码")
    sshPort: Optional[int] = Field(default=22, description="SSH端口")
    logPath: str = Field(..., description="日志文件路径或日志文件夹路径")
    lastCollectTime: Optional[str] = Field(default=None, description="上次采集时间，格式：YYYY-MM-DD HH:MM:SS，为空表示全量采集")
    logConfig: Optional[LogConfig] = Field(default_factory=LogConfig, description="日志解析配置")
    targetDb: ContainerTargetDb = Field(..., description="目标数据库信息")

class ContainerLogSyncResponse(BaseModel):
    """容器日志解析同步响应"""
    code: int = Field(..., description="状态码")
    message: str = Field(..., description="成功或失败消息")
    data: Optional[dict] = Field(None, description="采集统计信息")

class GitSyncResponse(BaseModel):
    """Git代码拉取同步响应"""
    code: int = Field(..., description="状态码")
    message: str = Field(..., description="成功或失败消息")
    data: Optional[dict] = Field(None, description="拉取统计信息")

class GitSyncRequest(BaseModel):
    """Git代码拉取同步请求"""
    projectId: str = Field(..., description="项目编号")
    gitUrl: str = Field(..., description="Git仓库地址")
    branchName: str = Field(default="main", description="分支名称")
    collectType: int = Field(default=0, description="采集数据类型（固定为0：代码）")
    targetDb: "GitTargetDb" = Field(..., description="目标数据库信息")

class GitTargetDb(BaseModel):
    """Git同步目标数据库配置"""
    host: str = Field(..., description="目标主机IP")
    port: int = Field(..., description="目标端口")
    username: str = Field(..., description="数据库用户名")
    password: str = Field(..., description="数据库密码")
    database: str = Field(..., description="目标数据库名")
    dbType: str = Field(default="mysql", description="数据库类型：mysql / dameng")
    table: str = Field(..., description="目标表名")
    projectIdField: str = Field(..., description="项目编号对应字段名")
    dataTypeField: str = Field(..., description="数据类型对应字段名")
    codePathField: str = Field(..., description="代码路径对应字段名")

class SchemaSyncResponse(BaseModel):
    """数据库结构保存响应"""
    code: int = Field(..., description="状态码")
    message: str = Field(..., description="成功或失败消息")
    data: Optional[dict] = Field(None, description="保存统计信息")

class SchemaSourceDb(BaseModel):
    """数据库结构源数据库配置"""
    host: str = Field(..., description="源主机IP")
    port: int = Field(..., description="源端口")
    username: str = Field(..., description="源用户名")
    password: str = Field(..., description="源密码")
    database: str = Field(..., description="源数据库名")
    dbType: str = Field(default="mysql", description="源数据库类型：mysql / dameng")

class SchemaTargetDb(BaseModel):
    """数据库结构目标数据库配置"""
    host: str = Field(..., description="目标主机IP")
    port: int = Field(..., description="目标端口")
    username: str = Field(..., description="数据库用户名")
    password: str = Field(..., description="数据库密码")
    database: str = Field(..., description="目标数据库名")
    dbType: str = Field(default="mysql", description="数据库类型：mysql / dameng")
    table: str = Field(..., description="目标表名")
    projectIdField: str = Field(..., description="项目编号对应字段名")
    dataTypeField: str = Field(..., description="数据类型对应字段名")
    schemaPathField: str = Field(..., description="schema文件路径对应字段名")

class SchemaSyncRequest(BaseModel):
    """数据库结构保存请求"""
    projectId: str = Field(..., description="项目编号")
    collectType: int = Field(default=1, description="采集数据类型（固定为1：数据库结构）")
    sourceDb: "SchemaSourceDb" = Field(..., description="源数据库信息")
    targetDb: "SchemaTargetDb" = Field(..., description="目标数据库信息")


# ==================== 工具函数 ====================

def filter_incremental_log(lines: list, last_collect_time: str) -> list:
    """增量过滤日志：只返回时间戳大于上次采集时间的日志"""
    time_pattern = re.compile(r'\[(\w+)\]\s+(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2})')
    filtered_lines = []
    for line in lines:
        match = time_pattern.match(line)
        if match:
            line_time = match.group(2)
            if line_time > last_collect_time:
                filtered_lines.append(line)
        else:
            if filtered_lines:
                filtered_lines.append(line)
    return filtered_lines

def read_log_via_ssh(host: str, port: int, username: str, password: str,
                     container_name: str, log_path: str,
                     last_collect_line: int = 0, charset: str = "UTF-8") -> tuple:
    """通过SSH连接读取容器内的日志文件"""
    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    try:
        client.connect(host, port=port, username=username, password=password, timeout=30)
        wc_cmd = f"docker exec {container_name} wc -l < {log_path} 2>/dev/null || echo 0"
        stdin, stdout, stderr = client.exec_command(wc_cmd, timeout=30)
        total_lines = int(stdout.read().decode(charset).strip())

        if last_collect_line > 0 and total_lines > last_collect_line:
            lines_to_read = total_lines - last_collect_line
            cmd = f"docker exec {container_name} tail -n {lines_to_read} {log_path}"
        elif last_collect_line > 0 and total_lines == last_collect_line:
            return ([], total_lines)
        else:
            cmd = f"docker exec {container_name} cat {log_path}"

        stdin, stdout, stderr = client.exec_command(cmd, timeout=60)
        output = stdout.read().decode(charset, errors='replace')
        error = stderr.read().decode(charset, errors='replace')
        if error and not output:
            raise RuntimeError(f"读取日志失败: {error}")
        lines = [line for line in output.split('\n') if line.strip()]
        return (lines, total_lines)
    finally:
        client.close()

def read_log_via_docker_api(container_ip: str, container_name: str,
                            log_path: str, last_collect_line: int = 0) -> tuple:
    """通过Docker API读取容器内的日志文件"""
    import platform
    try:
        if container_ip == '127.0.0.1' or container_ip == 'localhost':
            if platform.system() == 'Windows':
                client = docker.DockerClient(base_url='npipe:////./pipe/docker_engine')
            else:
                client = docker.DockerClient(base_url='unix:///var/run/docker.sock')
        else:
            client = docker.DockerClient(base_url=f'tcp://{container_ip}:2375')

        container = client.containers.get(container_name)
        wc_result = container.exec_run(['/bin/sh', '-c', f'cat {log_path} | wc -l'])
        output = wc_result.output.decode('utf-8').strip()
        total_lines = int(output) if output.isdigit() else 0

        if last_collect_line > 0 and total_lines > last_collect_line:
            lines_to_read = total_lines - last_collect_line
            result = container.exec_run(['/bin/sh', '-c', f'tail -n {lines_to_read} {log_path}'])
            output = result.output.decode('utf-8', errors='replace')
            lines = [line for line in output.split('\n') if line.strip()]
            return (lines, total_lines)
        elif last_collect_line > 0 and total_lines == last_collect_line:
            return ([], total_lines)
        else:
            result = container.exec_run(['/bin/sh', '-c', f'cat {log_path}'])
            output = result.output.decode('utf-8', errors='replace')
            lines = [line for line in output.split('\n') if line.strip()]
            return (lines, total_lines)
    except docker.errors.NotFound:
        raise RuntimeError(f"容器不存在: {container_name}")
    except docker.errors.APIError as e:
        raise RuntimeError(f"Docker API错误: {str(e)}")

def get_log_files_via_ssh(host: str, port: int, username: str, password: str,
                          container_name: str, log_path: str) -> list:
    """通过SSH获取容器中的日志文件列表"""
    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    try:
        client.connect(host, port=port, username=username, password=password, timeout=30)
        test_cmd = f"docker exec {container_name} test -f {log_path} && echo 'file' || test -d {log_path} && echo 'dir' || echo 'none'"
        stdin, stdout, stderr = client.exec_command(test_cmd, timeout=30)
        result = stdout.read().decode('utf-8', errors='replace').strip()

        if result == 'file':
            return [log_path]
        elif result == 'dir':
            ls_cmd = f"docker exec {container_name} ls -1t {log_path}"
            stdin, stdout, stderr = client.exec_command(ls_cmd, timeout=30)
            files_output = stdout.read().decode('utf-8', errors='replace').strip()
            files = [f.strip() for f in files_output.split('\n') if f.strip()]
            full_paths = [f"{log_path.rstrip('/')}/{f}" for f in files if f]
            return full_paths
        else:
            return []
    except Exception as e:
        raise RuntimeError(f"获取日志文件列表失败: {str(e)}")
    finally:
        client.close()

def get_log_files_via_docker_api(container_ip: str, container_name: str, log_path: str) -> list:
    """通过Docker API获取容器中的日志文件列表"""
    import platform
    try:
        if container_ip == '127.0.0.1' or container_ip == 'localhost':
            if platform.system() == 'Windows':
                client = docker.DockerClient(base_url='npipe:////./pipe/docker_engine')
            else:
                client = docker.DockerClient(base_url='unix:///var/run/docker.sock')
        else:
            client = docker.DockerClient(base_url=f'tcp://{container_ip}:2375')

        container = client.containers.get(container_name)
        test_result = container.exec_run(['/bin/sh', '-c', f'test -f {log_path} && echo "file" || test -d {log_path} && echo "dir" || echo "none"'])
        result = test_result.output.decode('utf-8').strip()

        if result == 'file':
            return [log_path]
        elif result == 'dir':
            ls_result = container.exec_run(['/bin/sh', '-c', f'ls -1t {log_path}'])
            files_output = ls_result.output.decode('utf-8', errors='replace').strip()
            files = [f.strip() for f in files_output.split('\n') if f.strip()]
            full_paths = [f"{log_path.rstrip('/')}/{f}" for f in files if f]
            return full_paths
        else:
            return []
    except docker.errors.NotFound:
        raise RuntimeError(f"容器不存在: {container_name}")
    except docker.errors.APIError as e:
        raise RuntimeError(f"Docker API错误: {str(e)}")

def parse_log_content(lines: list, level: str = "ERROR",
                      multi_line: bool = True,
                      stack_trace_lines: int = 50) -> list:
    """解析日志内容，提取指定级别的错误信息"""
    import re
    from datetime import datetime

    log_pattern = re.compile(
        r'\[(\w+)\s*\]\s+(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2})\s+-\[\]-'
        r'\[([^\]]+)\]\s+'
        r'([^\s]+)\s+'
        r'(?:\(([^:]+):(\d+)\)\s+)?-\s+'
        r'(.*)'
    )

    errors = []
    current_error = None

    for line in lines:
        match = log_pattern.match(line)

        if match:
            log_level = match.group(1)

            if log_level == level:
                if current_error:
                    errors.append(current_error)

                current_error = {
                    'operation_time': match.group(2),
                    'thread_name': match.group(3),
                    'class_name': match.group(4),
                    'file_name': match.group(5),
                    'line_number': match.group(6),
                    'message': match.group(7) if match.group(7) else "",
                    'stack_trace': []
                }
        elif multi_line and current_error:
            stripped = line.strip()
            if stripped.startswith('\tat ') or stripped.startswith('at '):
                if len(current_error['stack_trace']) < stack_trace_lines:
                    current_error['stack_trace'].append(stripped)
            elif stripped and not stripped.startswith('\t'):
                errors.append(current_error)
                current_error = None

    if current_error:
        errors.append(current_error)

    return errors

def format_error_message(error: dict) -> str:
    """格式化错误日志为字符串"""
    parts = [
        f"时间: {error['operation_time']}",
        f"线程: {error['thread_name']}",
        f"类: {error['class_name']}",
        f"文件: {error['file_name']}:{error['line_number']}",
        f"消息: {error['message']}"
    ]

    if error['stack_trace']:
        parts.append("堆栈:")
        parts.extend(error['stack_trace'])

    return "\n".join(parts)

def parse_document(file_path: str, collect_mode: str, save_path: str = None) -> dict:
    """
    解析Word文档内容
    支持.doc和.docx格式的章节解析和图片提取
    """
    import os

    if not os.path.exists(file_path):
        return {"error": f"文件不存在: {file_path}"}

    ext = os.path.splitext(file_path)[1].lower()
    if ext not in ['.doc', '.docx']:
        return {"error": f"不支持的文件格式: {ext}，仅支持.doc和.docx格式"}

    result = {}

    try:
        from docx import Document
    except ImportError:
        return {"error": "python-docx 库未安装"}

    try:
        doc = Document(file_path)

        if collect_mode == "章节":
            root = {
                "title": "",
                "level": 0,
                "children": []
            }

            stack = [root]

            for para in doc.paragraphs:
                text = para.text.strip()
                if not text:
                    continue

                level = 0
                if para.style.name == 'Title':
                    level = 0
                elif para.style.name == 'Heading 1':
                    level = 1
                elif para.style.name == 'Heading 2':
                    level = 2
                elif para.style.name == 'Heading 3':
                    level = 3
                elif para.style.name.startswith('Heading'):
                    try:
                        level = int(para.style.name.replace('Heading ', ''))
                    except:
                        level = 1
                elif para.style.name.startswith('标题'):
                    try:
                        level = int(para.style.name.replace('标题 ', '').replace('标题', '1'))
                    except:
                        level = 1
                else:
                    continue

                new_node = {
                    "title": text,
                    "level": level,
                    "children": []
                }

                while len(stack) > 1 and stack[-1]["level"] >= level:
                    stack.pop()

                stack[-1]["children"].append(new_node)
                stack.append(new_node)

            if not root["title"]:
                root["title"] = os.path.splitext(os.path.basename(file_path))[0]

            if not root["children"]:
                result = root
            else:
                result = root

        elif collect_mode == "图片":
            if not save_path:
                return {"error": "图片采集模式需要提供 savePath 参数"}

            images = []
            os.makedirs(save_path, exist_ok=True)

            img_count = 0

            for shape in doc.inline_shapes:
                if shape.type == 3:
                    try:
                        image = shape._inline.graphic.graphicData.pic.blipFill.blip
                        rId = image.embed

                        image_part = doc.part.related_parts[rId]
                        image_bytes = image_part.blob

                        content_type = image_part.content_type
                        if 'png' in content_type:
                            img_ext = '.png'
                        elif 'jpeg' in content_type or 'jpg' in content_type:
                            img_ext = '.jpg'
                        elif 'gif' in content_type:
                            img_ext = '.gif'
                        else:
                            img_ext = '.png'

                        img_path = os.path.join(save_path, f"img_{img_count}{img_ext}")
                        with open(img_path, 'wb') as f:
                            f.write(image_bytes)

                        images.append(img_path.replace('\\', '/'))
                        img_count += 1
                    except Exception:
                        continue

            for rel in doc.part.rels.values():
                if "image" in rel.target_ref:
                    try:
                        image_part = rel.target_part
                        image_bytes = image_part.blob

                        content_type = image_part.content_type
                        if 'png' in content_type:
                            img_ext = '.png'
                        elif 'jpeg' in content_type or 'jpg' in content_type:
                            img_ext = '.jpg'
                        elif 'gif' in content_type:
                            img_ext = '.gif'
                        else:
                            img_ext = '.png'

                        img_path = os.path.join(save_path, f"img_{img_count}{img_ext}")
                        with open(img_path, 'wb') as f:
                            f.write(image_bytes)

                        images.append(img_path.replace('\\', '/'))
                        img_count += 1
                    except Exception:
                        continue

            result = {"images": images}
        else:
            return {"error": f"不支持的采集模式: {collect_mode}"}

    except Exception as e:
        return {"error": f"解析文档失败: {str(e)}"}

    return result


# ==================== FastAPI 应用 ====================

app = FastAPI(
    title="采集服务接口",
    description="提供6个核心数据采集与同步接口",
    version="1.0.0"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ==================== 接口1：数据库表同步 ====================

@app.post("/api/collect/db-sync", response_model=DbTableSyncResponse, tags=["采集接口"])
async def sync_db_table(request: DbTableSyncRequest):
    """数据库表同步 - 同步源数据库表到目标数据库"""
    print(f"[INFO] 开始数据库表同步...")
    print(f"[INFO] 项目ID: {request.projectId}")

    try:
        source_db = request.sourceDb
        target_db = request.targetDb

        # 连接源数据库
        if source_db.dbType == "dameng":
            source_conn = pyodbc.connect(
                f"DRIVER={{DM8 ODBC DRIVER}};SERVER={source_db.host}:{source_db.port};"
                f"UID={source_db.username};PWD={source_db.password};SCHEMA={source_db.database};"
            )
            source_quote_char = '"'
        else:
            source_conn = pymysql.connect(
                host=source_db.host,
                port=source_db.port,
                user=source_db.username,
                password=source_db.password,
                database=source_db.database,
                charset='utf8mb4'
            )
            source_quote_char = '`'

        source_cursor = source_conn.cursor()
        source_cursor.execute(f"SELECT * FROM {source_db.table} LIMIT 1")
        source_fields = [desc[0] for desc in source_cursor.description]

        # 获取源数据库中项目ID对应的字段名
        source_project_id_field = source_db.projectIdField

        # 连接目标数据库
        if target_db.dbType == "dameng":
            target_conn = pyodbc.connect(
                f"DRIVER={{DM8 ODBC DRIVER}};SERVER={target_db.host}:{target_db.port};"
                f"UID={target_db.username};PWD={target_db.password};SCHEMA={target_db.database};"
            )
            quote_char = '"'
            placeholder = "?"
        else:
            target_conn = pymysql.connect(
                host=target_db.host,
                port=target_db.port,
                user=target_db.username,
                password=target_db.password,
                database=target_db.database,
                charset='utf8mb4'
            )
            quote_char = '`'
            placeholder = "%s"

        target_cursor = target_conn.cursor()

        # 如果是达梦数据库且目标表可能有自增列，开启IDENTITY_INSERT
        if target_db.dbType == "dameng":
            target_cursor.execute(f"SET IDENTITY_INSERT {quote_char}{target_db.table}{quote_char} ON")
            target_conn.commit()

        # 获取源数据（根据projectId过滤）
        if source_db.dbType == "dameng":
            source_placeholder = "?"
        else:
            source_placeholder = "%s"
        
        select_sql = f"SELECT * FROM {source_quote_char}{source_db.table}{source_quote_char} WHERE {source_quote_char}{source_project_id_field}{source_quote_char} = {source_placeholder}"
        source_cursor.execute(select_sql, (request.projectId,))
        rows = source_cursor.fetchall()

        # 执行同步
        field_map = {m.targetField: m.sourceField for m in request.fieldMapping}
        inserted_count = 0
        updated_count = 0

        for row in rows:
            row_dict = dict(zip(source_fields, row))
            unique_values = tuple(row_dict.get(field_map.get(f), row_dict.get(f, '')) for f in request.uniqueFields)

            # 检查是否已存在
            where_clause = " AND ".join([f"{quote_char}{f}{quote_char}={placeholder}" for f in request.uniqueFields])
            check_sql = f"SELECT COUNT(*) FROM {quote_char}{target_db.table}{quote_char} WHERE {where_clause}"
            target_cursor.execute(check_sql, unique_values)
            exists = target_cursor.fetchone()[0] > 0

            if exists:
                set_clause = ", ".join([f"{quote_char}{m.targetField}{quote_char}={placeholder}" for m in request.fieldMapping])
                update_sql = f"UPDATE {quote_char}{target_db.table}{quote_char} SET {set_clause} WHERE {where_clause}"
                update_values = [row_dict.get(field_map.get(m.targetField, m.targetField)) for m in request.fieldMapping] + list(unique_values)
                target_cursor.execute(update_sql, update_values)
                updated_count += 1
            else:
                insert_fields = ", ".join([quote_char + m.targetField + quote_char for m in request.fieldMapping])
                insert_values_placeholder = ", ".join([placeholder] * len(request.fieldMapping))
                insert_sql = f"INSERT INTO {quote_char}{target_db.table}{quote_char} ({insert_fields}) VALUES ({insert_values_placeholder})"
                insert_values = [row_dict.get(field_map.get(m.targetField, m.targetField)) for m in request.fieldMapping]
                target_cursor.execute(insert_sql, insert_values)
                inserted_count += 1

        target_conn.commit()

        # 如果是达梦数据库，关闭IDENTITY_INSERT
        if target_db.dbType == "dameng":
            target_cursor.execute(f"SET IDENTITY_INSERT {quote_char}{target_db.table}{quote_char} OFF")
            target_conn.commit()

        source_cursor.close()
        source_conn.close()
        target_cursor.close()
        target_conn.close()

        print(f"[INFO] 数据库表同步成功: 插入 {inserted_count} 条, 更新 {updated_count} 条")
        return DbTableSyncResponse(code=200, message=f"数据库表同步成功: 插入 {inserted_count} 条, 更新 {updated_count} 条")

    except Exception as e:
        print(f"[ERROR] 数据库表同步失败: {str(e)}")
        return DbTableSyncResponse(code=500, message=f"数据库表同步失败: {str(e)}")


# ==================== 接口2：API接口同步 ====================

@app.post("/api/collect/api-sync", response_model=ApiSyncResponse, tags=["采集接口"])
async def sync_api(request: ApiSyncRequest):
    """API接口同步 - 调用外部API并将响应同步到数据库"""
    print(f"[INFO] 开始API接口同步...")
    print(f"[INFO] 项目ID: {request.projectId}")
    print(f"[INFO] API URL: {request.apiInfo.url}")

    try:
        method = request.apiInfo.method.upper()
        headers = request.apiInfo.headers or {}
        params = None

        if method == "GET":
            response = requests.get(request.apiInfo.url, headers=headers, params=request.apiInfo.params)
        elif method == "POST":
            if request.apiInfo.paramsType == "json":
                params = json.loads(request.apiInfo.params) if request.apiInfo.params else {}
                response = requests.post(request.apiInfo.url, headers=headers, json=params)
            else:
                params = request.apiInfo.params
                response = requests.post(request.apiInfo.url, headers=headers, data=params)
        else:
            return ApiSyncResponse(code=400, message=f"不支持的请求方法: {method}")

        response.raise_for_status()
        json_response = response.json()

        # 写入目标数据库
        target_db = request.targetDb
        if target_db.dbType == "dameng":
            conn = pyodbc.connect(
                f"DRIVER={{DM8 ODBC DRIVER}};SERVER={target_db.host}:{target_db.port};"
                f"UID={target_db.username};PWD={target_db.password};SCHEMA={target_db.database};"
            )
            quote_char = '"'
            placeholder = "?"
        else:
            conn = pymysql.connect(
                host=target_db.host,
                port=target_db.port,
                user=target_db.username,
                password=target_db.password,
                database=target_db.database,
                charset='utf8mb4'
            )
            quote_char = '`'
            placeholder = "%s"

        cursor = conn.cursor()

        insert_sql = f"""
        INSERT INTO {quote_char}{target_db.table}{quote_char} (
            {quote_char}{target_db.projectIdField}{quote_char},
            {quote_char}{target_db.dataTypeField}{quote_char},
            {quote_char}{target_db.jsonResponseField}{quote_char}
        ) VALUES ({placeholder}, {placeholder}, {placeholder})
        """

        cursor.execute(insert_sql, (
            request.projectId,
            str(request.collectType),
            json.dumps(json_response, ensure_ascii=False)
        ))
        conn.commit()
        cursor.close()
        conn.close()

        print(f"[INFO] API接口同步成功")
        return ApiSyncResponse(code=200, message="API接口同步成功")

    except requests.exceptions.RequestException as e:
        print(f"[ERROR] API请求失败: {str(e)}")
        return ApiSyncResponse(code=503, message=f"API请求失败: {str(e)}")
    except Exception as e:
        print(f"[ERROR] API接口同步失败: {str(e)}")
        return ApiSyncResponse(code=500, message=f"API接口同步失败: {str(e)}")


# ==================== 接口3：文档接口同步 ====================

@app.post("/api/collect/doc-sync", response_model=DocSyncResponse, tags=["采集接口"])
async def sync_doc(request: Dict[str, Any]):
    """文档接口同步 - 解析文档章节或提取图片"""
    print(f"[INFO] 开始文档接口同步...")

    try:
        collect_mode = request.get("collectMode", "")
        file_path = request.get("filePath", "")
        save_path = request.get("savePath", "")

        print(f"[INFO] 采集模式: {collect_mode}")
        print(f"[INFO] 文件路径: {file_path}")

        data = parse_document(file_path, collect_mode, save_path)

        if "error" in data:
            return DocSyncResponse(code=400, message=data["error"])

        return DocSyncResponse(code=200, message="文档解析成功", data=data)

    except Exception as e:
        print(f"[ERROR] 文档接口同步失败: {str(e)}")
        return DocSyncResponse(code=500, message=f"文档接口同步失败: {str(e)}")


# ==================== 接口4：容器日志解析同步 ====================

@app.post("/api/collect/container-log-sync", response_model=ContainerLogSyncResponse, tags=["采集接口"])
async def sync_container_log(request: ContainerLogSyncRequest):
    """容器日志解析同步 - 解析容器日志并同步到数据库"""
    print(f"[INFO] 开始读取容器日志...")
    print(f"[INFO] 容器IP: {request.containerIp}, 容器名: {request.containerName}, 认证方式: {request.containerAuthType}")

    try:
        all_errors = []
        total_lines_read = 0
        max_timestamp = None

        log_config = request.logConfig
        level = log_config.level if log_config and log_config.level else "ERROR"
        multi_line = log_config.multiLine if log_config and log_config.multiLine else True
        stack_trace_lines = log_config.stackTraceLines if log_config and log_config.stackTraceLines else 50
        charset = log_config.charset if log_config and log_config.charset else "UTF-8"

        last_collect_time = request.lastCollectTime

        if request.containerAuthType == "dockerApi":
            log_files = get_log_files_via_docker_api(request.containerIp, request.containerName, request.logPath)
        else:
            log_files = get_log_files_via_ssh(
                request.containerIp, request.sshPort or 22,
                request.sshUsername or "", request.sshPassword or "",
                request.containerName, request.logPath
            )

        print(f"[INFO] 找到 {len(log_files)} 个日志文件")

        for log_file in log_files:
            print(f"[INFO] 正在处理日志文件: {log_file}")

            if request.containerAuthType == "dockerApi":
                lines, _ = read_log_via_docker_api(request.containerIp, request.containerName, log_file)
            else:
                lines, _ = read_log_via_ssh(
                    request.containerIp, request.sshPort or 22,
                    request.sshUsername or "", request.sshPassword or "",
                    request.containerName, log_file,
                    charset=charset
                )

            print(f"[INFO] 读取文件 {log_file}，行数: {len(lines)}")
            total_lines_read += len(lines)

            errors = parse_log_content(lines, level, multi_line, stack_trace_lines)
            print(f"[INFO] 解析到 {len(errors)} 条错误日志")

            if last_collect_time:
                from datetime import datetime
                last_collect_dt = datetime.strptime(last_collect_time, '%Y-%m-%d %H:%M:%S')
                filtered_errors = []
                for error in errors:
                    error_time_str = error.get('operation_time', '')
                    if error_time_str:
                        try:
                            error_dt = datetime.strptime(error_time_str, '%Y-%m-%d %H:%M:%S')
                            if error_dt >= last_collect_dt:
                                filtered_errors.append(error)
                                if not max_timestamp or error_dt > datetime.strptime(max_timestamp, '%Y-%m-%d %H:%M:%S'):
                                    max_timestamp = error_time_str
                        except:
                            filtered_errors.append(error)
                all_errors.extend(filtered_errors)
            else:
                all_errors.extend(errors)
                for error in errors:
                    error_time_str = error.get('operation_time', '')
                    if error_time_str and (not max_timestamp or error_time_str > max_timestamp):
                        max_timestamp = error_time_str

        print(f"[INFO] 共读取 {total_lines_read} 行日志，解析到 {len(all_errors)} 条错误日志")

        if not all_errors:
            return ContainerLogSyncResponse(
                code=200,
                message="没有新的日志数据" if total_lines_read == 0 else "没有解析到指定级别的错误日志",
                data={"totalLines": total_lines_read, "errorLines": 0}
            )

        for error in all_errors:
            if error.get('operation_time'):
                if max_timestamp is None or error['operation_time'] > max_timestamp:
                    max_timestamp = error['operation_time']

        last_collect_time = max_timestamp if max_timestamp else last_collect_time

        inserted_count = 0
        target_db = request.targetDb
        db_type = target_db.dbType

        if db_type == "dameng":
            conn = pyodbc.connect(
                f"DRIVER={{DM8 ODBC DRIVER}};SERVER={target_db.host}:{target_db.port};"
                f"UID={target_db.username};PWD={target_db.password};SCHEMA={target_db.database};"
            )
            quote_char = '"'
            placeholder = "?"
        else:
            conn = pymysql.connect(
                host=target_db.host,
                port=target_db.port,
                user=target_db.username,
                password=target_db.password,
                database=target_db.database,
                charset='utf8mb4'
            )
            quote_char = '`'
            placeholder = "%s"

        cursor = conn.cursor()
        table_name = target_db.table

        if db_type == "mysql":
            cursor.execute(f"SHOW TABLES LIKE '{table_name}'")
            table_exists = cursor.fetchone() is not None
        else:
            cursor.execute(f"SELECT COUNT(*) FROM ALL_TABLES WHERE OWNER = '{target_db.database}' AND TABLE_NAME = '{table_name}'")
            table_exists = cursor.fetchone()[0] > 0

        if not table_exists:
            create_sql = f"""
            CREATE TABLE {quote_char}{table_name}{quote_char} (
                {quote_char}{target_db.projectIdField}{quote_char} VARCHAR(64),
                {quote_char}{target_db.operationTimeField}{quote_char} VARCHAR(64),
                {quote_char}{target_db.errorInfoField}{quote_char} TEXT
            )
            """
            cursor.execute(create_sql)
            conn.commit()

        for error in all_errors:
            try:
                error_message = format_error_message(error)
                insert_sql = f"""
                INSERT INTO {quote_char}{table_name}{quote_char} (
                    {quote_char}{target_db.projectIdField}{quote_char},
                    {quote_char}{target_db.operationTimeField}{quote_char},
                    {quote_char}{target_db.errorInfoField}{quote_char}
                ) VALUES ({placeholder}, {placeholder}, {placeholder})
                """
                cursor.execute(insert_sql, (
                    request.projectId,
                    error.get('operation_time', ''),
                    error_message
                ))
                inserted_count += 1
            except Exception as e:
                print(f"[WARN] 插入数据失败: {str(e)}")

        conn.commit()
        cursor.close()
        conn.close()

        print(f"[INFO] 成功插入 {inserted_count} 条数据")

        return ContainerLogSyncResponse(
            code=200,
            message="容器日志同步成功",
            data={
                "taskId": f"TASK_LOG_{datetime.now().strftime('%Y%m%d_%H%M%S')}",
                "totalLines": total_lines_read,
                "errorLines": len(all_errors),
                "insertedRows": inserted_count,
                "lastCollectTime": last_collect_time,
                "maxTimestamp": max_timestamp
            }
        )

    except FileNotFoundError as e:
        return ContainerLogSyncResponse(code=404, message=f"日志文件不存在: {str(e)}", data=None)
    except RuntimeError as e:
        return ContainerLogSyncResponse(code=400, message=f"运行时错误: {str(e)}", data=None)
    except Exception as e:
        import traceback
        error_detail = traceback.format_exc()
        print(f"[ERROR] {error_detail}")
        return ContainerLogSyncResponse(code=500, message=f"容器日志同步失败: {str(e)}", data=None)


# ==================== 接口5：Git代码拉取同步 ====================

@app.post("/api/collect/git-sync", response_model=GitSyncResponse, tags=["采集接口"])
async def sync_git(request: GitSyncRequest):
    """Git代码拉取同步 - 从Git仓库拉取代码并同步路径到数据库"""
    print(f"[INFO] 开始Git代码拉取...")
    print(f"[INFO] 项目ID: {request.projectId}")
    print(f"[INFO] Git仓库: {request.gitUrl}")
    print(f"[INFO] 分支: {request.branchName}")

    try:
        if request.collectType != 0:
            return GitSyncResponse(code=400, message=f"collectType必须为0（代码），当前值为{request.collectType}", data=None)

        base_repo_path = os.path.join(os.getcwd(), "repos")
        if not os.path.exists(base_repo_path):
            os.makedirs(base_repo_path, exist_ok=True)

        project_repo_path = os.path.join(base_repo_path, request.projectId, request.branchName).replace('\\', '/')

        git_url = request.gitUrl
        while '`' in git_url:
            git_url = git_url.replace('`', '')
        git_url = git_url.strip()
        print(f"[INFO] Git仓库: {git_url}")

        if os.path.exists(project_repo_path):
            try:
                import stat
                def remove_readonly(func, path, _):
                    os.chmod(path, stat.S_IWRITE)
                    func(path)
                shutil.rmtree(project_repo_path, onerror=remove_readonly)
                print(f"[INFO] 已删除旧版本代码: {project_repo_path}")
            except Exception as e:
                print(f"[WARN] 删除旧目录失败，跳过删除: {e}")

        os.makedirs(project_repo_path, exist_ok=True)
        print(f"[INFO] 开始克隆代码到: {project_repo_path}")

        try:
            repo = Repo.clone_from(git_url, project_repo_path, branch=request.branchName)
            print(f"[INFO] 代码克隆成功")
        except Exception:
            import subprocess
            clone_cmd = f'git clone -b {request.branchName} {git_url} {project_repo_path}'
            result = subprocess.run(clone_cmd, shell=True, capture_output=True, text=True)
            if result.returncode != 0:
                raise RuntimeError(f"Git克隆失败: {result.stderr}")
            print(f"[INFO] 代码克隆成功")

        files_count = 0
        for root, dirs, files in os.walk(project_repo_path):
            if '.git' in root:
                continue
            files_count += len([f for f in files if not f.startswith('.')])

        print(f"[INFO] 代码文件数量: {files_count}")

        db_type = request.targetDb.dbType
        if db_type == "dameng":
            conn = pyodbc.connect(
                f"DRIVER={{DM8 ODBC DRIVER}};SERVER={request.targetDb.host}:{request.targetDb.port};"
                f"UID={request.targetDb.username};PWD={request.targetDb.password};SCHEMA={request.targetDb.database};"
            )
            quote_char = '"'
            placeholder = "?"
        else:
            conn = pymysql.connect(
                host=request.targetDb.host,
                port=request.targetDb.port,
                user=request.targetDb.username,
                password=request.targetDb.password,
                database=request.targetDb.database,
                charset='utf8mb4'
            )
            quote_char = '`'
            placeholder = "%s"

        cursor = conn.cursor()
        table_name = request.targetDb.table

        if db_type == "mysql":
            cursor.execute(f"SHOW TABLES LIKE '{table_name}'")
            table_exists = cursor.fetchone() is not None
        else:
            cursor.execute(f"SELECT COUNT(*) FROM ALL_TABLES WHERE OWNER = '{request.targetDb.database}' AND TABLE_NAME = '{table_name}'")
            table_exists = cursor.fetchone()[0] > 0

        if not table_exists:
            create_sql = f"""
            CREATE TABLE {quote_char}{table_name}{quote_char} (
                {quote_char}{request.targetDb.projectIdField}{quote_char} VARCHAR(64),
                {quote_char}{request.targetDb.dataTypeField}{quote_char} VARCHAR(64),
                {quote_char}{request.targetDb.codePathField}{quote_char} VARCHAR(512)
            )
            """
            cursor.execute(create_sql)
            conn.commit()

        insert_sql = f"""
        INSERT INTO {quote_char}{table_name}{quote_char} (
            {quote_char}{request.targetDb.projectIdField}{quote_char},
            {quote_char}{request.targetDb.dataTypeField}{quote_char},
            {quote_char}{request.targetDb.codePathField}{quote_char}
        ) VALUES ({placeholder}, {placeholder}, {placeholder})
        """
        cursor.execute(insert_sql, (request.projectId, "0", project_repo_path))
        conn.commit()
        cursor.close()
        conn.close()

        print(f"[INFO] Git代码拉取同步成功")
        return GitSyncResponse(
            code=200,
            message="Git代码拉取同步成功",
            data={
                "taskId": f"TASK_GIT_{datetime.now().strftime('%Y%m%d_%H%M%S')}",
                "gitUrl": request.gitUrl,
                "branchName": request.branchName,
                "localPath": project_repo_path,
                "filesCount": files_count
            }
        )

    except Exception as e:
        import traceback
        error_detail = traceback.format_exc()
        print(f"[ERROR] {error_detail}")
        error_message = str(e).lower()
        if 'git' in error_message or 'clone' in error_message or 'repository' in error_message:
            return GitSyncResponse(code=502, message=f"Git操作失败: {str(e)}", data=None)
        else:
            return GitSyncResponse(code=500, message=f"Git代码拉取同步失败: {str(e)}", data=None)


# ==================== 接口6：数据库结构保存 ====================

@app.post("/api/collect/schema-sync", response_model=SchemaSyncResponse, tags=["采集接口"])
async def sync_schema(request: SchemaSyncRequest):
    """数据库结构保存 - 导出源数据库结构并保存到数据库"""
    print(f"[INFO] 开始数据库结构保存...")
    print(f"[INFO] 项目ID: {request.projectId}")
    print(f"[INFO] 源数据库: {request.sourceDb.host}:{request.sourceDb.port}/{request.sourceDb.database}")

    try:
        if request.collectType != 1:
            return SchemaSyncResponse(code=400, message=f"collectType必须为1（数据库结构），当前值为{request.collectType}", data=None)

        schema_dir = os.path.join(os.getcwd(), "schemas", request.projectId)
        if not os.path.exists(schema_dir):
            os.makedirs(schema_dir, exist_ok=True)

        schema_file_path = os.path.join(schema_dir, f"{request.sourceDb.database}_{request.sourceDb.dbType}_schema.sql").replace('\\', '/')

        source_db_type = request.sourceDb.dbType
        print(f"[INFO] 正在导出源数据库结构...")

        tables = []
        schema_sql = f"-- Database Schema Export\n-- Source: {request.sourceDb.host}:{request.sourceDb.port}/{request.sourceDb.database}\n-- Source Type: {source_db_type}\n-- Export Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n\n"

        try:
            if source_db_type == "dameng":
                conn_str = (
                    f"DRIVER={{DM8 ODBC DRIVER}};"
                    f"SERVER={request.sourceDb.host}:{request.sourceDb.port};"
                    f"UID={request.sourceDb.username};"
                    f"PWD={request.sourceDb.password};"
                    f"SCHEMA={request.sourceDb.database};"
                )
                source_conn = pyodbc.connect(conn_str)
                source_cursor = source_conn.cursor()

                source_cursor.execute(f"SELECT TABLE_NAME FROM ALL_TABLES WHERE OWNER = '{request.sourceDb.database}'")
                tables = source_cursor.fetchall()
                print(f"[INFO] 源数据库共有 {len(tables)} 个表")

                for (table_name,) in tables:
                    schema_sql += f"\n-- ===========================================\n"
                    schema_sql += f"-- Table: {table_name}\n"
                    schema_sql += f"-- ===========================================\n"

                    source_cursor.execute(f"""
                        SELECT COLUMN_NAME, DATA_TYPE, DATA_LENGTH, DATA_PRECISION, DATA_SCALE, NULLABLE, DATA_DEFAULT
                        FROM ALL_TAB_COLUMNS
                        WHERE OWNER = '{request.sourceDb.database}' AND TABLE_NAME = '{table_name}'
                        ORDER BY COLUMN_ID
                    """)
                    columns = source_cursor.fetchall()

                    source_cursor.execute(f"""
                        SELECT COL.CONSTRAINT_NAME, COL.COLUMN_NAME
                        FROM ALL_CONSTRAINTS CON
                        JOIN ALL_CONS_COLUMNS COL ON CON.CONSTRAINT_NAME = COL.CONSTRAINT_NAME
                        WHERE CON.OWNER = '{request.sourceDb.database}'
                        AND CON.TABLE_NAME = '{table_name}'
                        AND CON.CONSTRAINT_TYPE = 'P'
                        ORDER BY COL.POSITION
                    """)
                    primary_keys = {col[1] for col in source_cursor.fetchall()}

                    schema_sql += f"CREATE TABLE \"{table_name}\" (\n"
                    column_defs = []
                    for col in columns:
                        col_name, data_type, data_length, data_precision, data_scale, nullable, default_val = col
                        col_def = f"    \"{col_name}\" {data_type}"
                        if data_type in ('VARCHAR', 'CHAR', 'NCHAR', 'NVARCHAR'):
                            col_def += f"({data_length})"
                        elif data_type in ('NUMBER', 'NUMERIC', 'DECIMAL'):
                            if data_precision is not None:
                                col_def += f"({data_precision}"
                                if data_scale is not None:
                                    col_def += f",{data_scale}"
                                col_def += ")"
                        if col_name in primary_keys:
                            col_def += " NOT NULL"
                        elif nullable == 'N':
                            col_def += " NOT NULL"
                        if default_val:
                            col_def += f" DEFAULT {default_val}"
                        column_defs.append(col_def)

                    schema_sql += ",\n".join(column_defs)
                    schema_sql += "\n);\n"

                    source_cursor.execute(f"""
                        SELECT INDEX_NAME, COLUMN_NAME
                        FROM ALL_IND_COLUMNS
                        WHERE INDEX_OWNER = '{request.sourceDb.database}'
                        AND TABLE_NAME = '{table_name}'
                        AND INDEX_NAME NOT IN (
                            SELECT CONSTRAINT_NAME FROM ALL_CONSTRAINTS
                            WHERE OWNER = '{request.sourceDb.database}' AND CONSTRAINT_TYPE = 'P'
                        )
                        ORDER BY INDEX_NAME, COLUMN_POSITION
                    """)
                    indexes = source_cursor.fetchall()

                    if indexes:
                        current_index = None
                        for idx_name, col_name in indexes:
                            if idx_name != current_index:
                                if current_index is not None:
                                    schema_sql += ";\n"
                                schema_sql += f"CREATE INDEX \"{idx_name}\" ON \"{table_name}\" (\"{col_name}\""
                                current_index = idx_name
                            else:
                                schema_sql += f", \"{col_name}\""
                        if current_index is not None:
                            schema_sql += ");\n"

            else:
                source_conn = pymysql.connect(
                    host=request.sourceDb.host,
                    port=request.sourceDb.port,
                    user=request.sourceDb.username,
                    password=request.sourceDb.password,
                    database=request.sourceDb.database,
                    charset='utf8mb4'
                )
                source_cursor = source_conn.cursor()

                source_cursor.execute(f"SHOW TABLES")
                tables = source_cursor.fetchall()
                print(f"[INFO] 源数据库共有 {len(tables)} 个表")

                for (table_name,) in tables:
                    source_cursor.execute(f"SHOW CREATE TABLE `{table_name}`")
                    create_result = source_cursor.fetchone()
                    if create_result:
                        schema_sql += f"\n-- Table: {table_name}\n"
                        schema_sql += f"DROP TABLE IF EXISTS `{table_name}`;\n"
                        schema_sql += create_result[1] + ";\n"

            source_cursor.close()
            source_conn.close()

            with open(schema_file_path, 'w', encoding='utf-8') as f:
                f.write(schema_sql)

            print(f"[INFO] Schema文件已保存: {schema_file_path}")
            print(f"[INFO] 共导出 {len(tables)} 个表的结构")

        except ImportError as e:
            return SchemaSyncResponse(code=500, message=f"缺少必要的库: {str(e)}", data=None)

        db_type = request.targetDb.dbType
        if db_type == "dameng":
            conn = pyodbc.connect(
                f"DRIVER={{DM8 ODBC DRIVER}};SERVER={request.targetDb.host}:{request.targetDb.port};"
                f"UID={request.targetDb.username};PWD={request.targetDb.password};SCHEMA={request.targetDb.database};"
            )
            quote_char = '"'
            placeholder = "?"
        else:
            conn = pymysql.connect(
                host=request.targetDb.host,
                port=request.targetDb.port,
                user=request.targetDb.username,
                password=request.targetDb.password,
                database=request.targetDb.database,
                charset='utf8mb4'
            )
            quote_char = '`'
            placeholder = "%s"

        cursor = conn.cursor()
        table_name = request.targetDb.table

        if db_type == "mysql":
            cursor.execute(f"SHOW TABLES LIKE '{table_name}'")
            table_exists = cursor.fetchone() is not None
        else:
            cursor.execute(f"SELECT COUNT(*) FROM ALL_TABLES WHERE OWNER = '{request.targetDb.database}' AND TABLE_NAME = '{table_name}'")
            table_exists = cursor.fetchone()[0] > 0

        if not table_exists:
            create_sql = f"""
            CREATE TABLE {quote_char}{table_name}{quote_char} (
                {quote_char}{request.targetDb.projectIdField}{quote_char} VARCHAR(64),
                {quote_char}{request.targetDb.dataTypeField}{quote_char} VARCHAR(64),
                {quote_char}{request.targetDb.schemaPathField}{quote_char} VARCHAR(512)
            )
            """
            cursor.execute(create_sql)
            conn.commit()

        insert_sql = f"""
        INSERT INTO {quote_char}{table_name}{quote_char} (
            {quote_char}{request.targetDb.projectIdField}{quote_char},
            {quote_char}{request.targetDb.dataTypeField}{quote_char},
            {quote_char}{request.targetDb.schemaPathField}{quote_char}
        ) VALUES ({placeholder}, {placeholder}, {placeholder})
        """
        cursor.execute(insert_sql, (request.projectId, "1", schema_file_path))
        conn.commit()
        cursor.close()
        conn.close()

        print(f"[INFO] 数据库结构保存成功")
        return SchemaSyncResponse(
            code=200,
            message="数据库结构保存成功",
            data={
                "taskId": f"TASK_SCHEMA_{datetime.now().strftime('%Y%m%d_%H%M%S')}",
                "sourceDb": f"{request.sourceDb.host}:{request.sourceDb.port}/{request.sourceDb.database}",
                "schemaFilePath": schema_file_path,
                "tablesCount": len(tables)
            }
        )

    except Exception as e:
        import traceback
        error_detail = traceback.format_exc()
        print(f"[ERROR] {error_detail}")
        error_message = str(e).lower()
        if 'connect' in error_message or 'connection' in error_message:
            return SchemaSyncResponse(code=501, message=f"数据库连接失败: {str(e)}", data=None)
        else:
            return SchemaSyncResponse(code=500, message=f"数据库结构保存失败: {str(e)}", data=None)


if __name__ == "__main__":
    import shutil

    port = 8000
    if len(sys.argv) > 1 and sys.argv[1] == "--port":
        port = int(sys.argv[2]) if len(sys.argv) > 2 else 8000

    print(f"\n{'='*60}")
    print(f"  采集服务接口已启动")
    print(f"{'='*60}")
    print(f"  API服务地址: http://0.0.0.0:{port}")
    print(f"  API文档地址: http://0.0.0.0:{port}/docs")
    print(f"{'='*60}\n")

    uvicorn.run(app, host="0.0.0.0", port=port)
