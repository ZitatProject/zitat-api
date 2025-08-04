from bottle import Bottle, request, response, run
from gevent.pywsgi import WSGIServer
from gevent import socket as gsocket
import json
import random
import os
import pymysql
from pymysql.cursors import DictCursor
import traceback
import time
import threading
import datetime
import yaml
import argparse
import multiprocessing
from multiprocessing import Process, Manager, Lock
import signal
import sys

app = Bottle()

@app.hook('after_request')
def enable_cors():
    response.headers['Access-Control-Allow-Origin'] = '*'
    response.headers['Access-Control-Allow-Methods'] = 'GET, POST, PUT, DELETE, OPTIONS'
    response.headers['Access-Control-Allow-Headers'] = 'Origin, Accept, Content-Type, Authorization'
    response.headers['Access-Control-Expose-Headers'] = 'Content-Type'
    response.headers['Access-Control-Max-Age'] = '86400'

@app.route('/', method='OPTIONS')
def handle_options():
    response.status = 204
    return

manager = Manager()
local_cache = None
request_timestamps = manager.list()
daily_requests = manager.Value('i', 0)
last_day_reset = manager.Value('i', int(datetime.date.today().strftime("%Y%m%d")))
stats_lock = Lock()
init_lock = Lock()
is_initialized = manager.Value('b', False)
local_request_count = 0
local_timestamps = []
sync_interval = 60
last_sync_time = time.time()

class APIConfig:
    def __init__(self, config_path=None):
        if config_path is None:
            config_path = os.path.join(os.path.dirname(__file__), 'api_config.yml')
        
        print(f"Loading configuration from: {config_path}")
        
        if not os.path.exists(config_path):
            default_config = {
                'admin': {
                    'auth_key': '',
                    'max_qps': 100,
                    'enable_stats': True,
                    'enable_admin': True,
                    'allowed_ips': ['127.0.0.1']
                },
                'database': {
                    'host': 'localhost',
                    'port': 3306,
                    'user': '',
                    'password': '',
                    'db': '',
                    'charset': 'utf8mb4',
                    'connect_timeout': 10,
                    'local_infile': True
                }
            }
            
            try:
                with open(config_path, 'w', encoding='utf-8') as f:
                    yaml.safe_dump(default_config, f, allow_unicode=True)
                print(f"Created default config file at: {config_path}")
            except Exception as e:
                print(f"Failed to create config file: {e}")
                raise RuntimeError(f"无法创建配置文件 {config_path}")

        try:
            with open(config_path, 'r', encoding='utf-8') as f:
                config_data = yaml.safe_load(f)

            admin_config = config_data.get('admin', {})
            self.ADMIN_KEY = admin_config.get('auth_key', '')
            self.max_qps = admin_config.get('max_qps', 100)
            self.enable_stats = admin_config.get('enable_stats', True)
            self.enable_admin = admin_config.get('enable_admin', True)
            self.admin_allowed_ips = admin_config.get('allowed_ips', ['127.0.0.1'])

            db_config = config_data.get('database', {})
            self.db_config = {
                'host': db_config.get('host', 'localhost'),
                'port': db_config.get('port', 3306),
                'user': db_config.get('user', ''),
                'password': db_config.get('password', ''),
                'db': db_config.get('db', ''),
                'charset': db_config.get('charset', 'utf8mb4'),
                'connect_timeout': db_config.get('connect_timeout', 10),
                'local_infile': db_config.get('local_infile', True)
            }
        except Exception as e:
            print(f"Config load failed: {e}")
            raise

    def update_db_config(self, new_config):
        for k in ['host', 'port', 'user', 'password', 'db', 'charset', 'connect_timeout', 'local_infile']:
            if k in new_config:
                self.db_config[k] = new_config[k]

try:
    config = APIConfig()
except Exception as e:
    print(f"配置加载失败: {e}")
    raise

def init_db():
    conn = None
    try:
        conn = pymysql.connect(**config.db_config)
        cursor = conn.cursor()
        print("数据库连接成功，开始检查表结构...")
    except pymysql.err.OperationalError as e:
        if e.args[0] == 1049:
            print("数据库不存在，程序退出")
            sys.exit()
        else:
            print(f"数据库连接失败：{str(e)}")
            raise

    try:
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS zitat (
            id INT NOT NULL,
            uid INT NOT NULL PRIMARY KEY AUTO_INCREMENT,
            type VARCHAR(50) NOT NULL,
            hitokoto TEXT NOT NULL,
            length INT NOT NULL DEFAULT 0,
            `from` VARCHAR(255),
            from_who VARCHAR(100),
            UNIQUE KEY uk_type_id (type, id)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        cursor.execute("""
        CREATE TABLE IF NOT EXISTS uuid_mapping (
            uuid VARCHAR(100) NOT NULL PRIMARY KEY,
            uid INT NOT NULL UNIQUE,
            FOREIGN KEY (uid) REFERENCES zitat(uid) ON DELETE CASCADE
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        cursor.execute("SELECT MAX(uid) FROM zitat")
        max_uid = cursor.fetchone()[0] or 0
        if max_uid > 0:
            cursor.execute(f"ALTER TABLE zitat AUTO_INCREMENT = {max_uid + 1}")

        conn.commit()
        print("数据库表结构初始化成功")
    except Exception as e:
        print(f"表结构操作失败：{str(e)}")
        if conn:
            conn.rollback()
        raise
    finally:
        if conn:
            conn.close()

def load_json_data():
    db_dir = os.path.join(os.path.dirname(__file__), 'db')
    all_data = []
    if not os.path.exists(db_dir):
        print(f"警告：db目录不存在 - {db_dir}")
        return all_data
    for filename in os.listdir(db_dir):
        if filename.endswith('.json'):
            partition = filename[:-5]
            try:
                with open(os.path.join(db_dir, filename), 'r', encoding='utf-8') as f:
                    data = json.load(f)
                    if not isinstance(data, list):
                        print(f"跳过{filename}：非列表格式")
                        continue
                    for item in data:
                        if not all(k in item for k in ['id', 'hitokoto', 'uuid']):
                            print(f"跳过{filename}：缺少必要字段")
                            continue
                        all_data.append({
                            'type': partition,
                            'id': item['id'],
                            'uuid': str(item['uuid']),
                            'hitokoto': item['hitokoto'],
                            'length': len(item['hitokoto']),
                            'from': item.get('from', ''),
                            'from_who': item.get('from_who', '')
                        })
            except Exception as e:
                print(f"读取{filename}失败：{e}")
    return all_data

def sync_to_db(json_data):
    if not json_data:
        print("无JSON数据可同步")
        return
    conn = None
    try:
        conn = pymysql.connect(**config.db_config, cursorclass=DictCursor)
        cursor = conn.cursor()
        conn.autocommit(False)

        cursor.execute("SELECT uuid FROM uuid_mapping")
        existing_uuids = {row['uuid'] for row in cursor.fetchall()}
        new_data = [item for item in json_data if item['uuid'] not in existing_uuids]
        if not new_data:
            print("无新增数据")
            return

        print(f"准备同步{len(new_data)}条新数据...")
        start_time = time.time()

        type_groups = {}
        for item in new_data:
            type_groups.setdefault(item['type'], []).append(item)

        type_max_ids = {}
        for t in type_groups:
            cursor.execute("SELECT MAX(id) AS max_id FROM zitat WHERE type = %s", (t,))
            type_max_ids[t] = cursor.fetchone()['max_id'] or 0

        cursor.execute("SELECT MAX(uid) AS max_uid FROM zitat")
        current_uid = (cursor.fetchone()['max_uid'] or 0) + 1

        zitat_vals = []
        uuid_vals = []
        for t, items in type_groups.items():
            cur_id = type_max_ids[t] + 1
            for it in items:
                zitat_vals.append((cur_id, current_uid, t, it['hitokoto'],
                                      it['length'], it['from'], it.get('from_who', '')))
                uuid_vals.append((it['uuid'], current_uid))
                cur_id += 1
                current_uid += 1

        cursor.executemany("""
            INSERT INTO zitat (id, uid, type, hitokoto, length, `from`, from_who)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
        """, zitat_vals)
        cursor.executemany("INSERT INTO uuid_mapping (uuid, uid) VALUES (%s, %s)", uuid_vals)
        conn.commit()
        elapsed = time.time() - start_time
        print(f"同步完成: {len(new_data)}条 | 耗时: {elapsed:.2f}s")
    except Exception as e:
        if conn:
            conn.rollback()
        print(f"同步过程中发生错误: {str(e)}")
        raise
    finally:
        if conn:
            conn.close()

def load_to_memory():
    global local_cache
    conn = None
    try:
        conn = pymysql.connect(**config.db_config, cursorclass=DictCursor)
        cursor = conn.cursor()
        cursor.execute("SELECT id, type, hitokoto, `from`, from_who, length, uid FROM zitat")
        rows = cursor.fetchall()

        all_data = [(r['id'], r['type'], r['hitokoto'], r['from'], r['from_who'], r['length'], r['uid']) for r in rows]

        categories = {}
        for item in all_data:
            categories.setdefault(item[1], []).append(item)

        random_indices = {'all': [random.randint(0, len(all_data) - 1)
                                  for _ in range(min(10000, len(all_data) * 2))]}
        for cat, items in categories.items():
            random_indices[cat] = [random.randint(0, len(items) - 1)
                                   for _ in range(min(5000, len(items) * 2))]

        local_cache = {'all': all_data, 'categories': categories, 'random_indices': random_indices}
        print(f"进程本地缓存加载完成 | 总条数: {len(all_data)}")
        return local_cache
    except Exception as e:
        print(f"内存加载失败：{e}")
        return {'all': [], 'categories': {}, 'random_indices': {'all': []}}
    finally:
        if conn:
            conn.close()

def reset_daily_requests():
    while True:
        now = datetime.datetime.now()
        tomorrow = now + datetime.timedelta(days=1)
        midnight = datetime.datetime.combine(tomorrow.date(), datetime.time.min)
        wait_seconds = (midnight - now).total_seconds()
        time.sleep(wait_seconds)
        with stats_lock:
            daily_requests.value = 0
            last_day_reset.value = int(datetime.date.today().strftime("%Y%m%d"))
        print(f"每日请求计数已重置: {datetime.date.today()}")

def update_request_stats():
    global local_request_count, local_timestamps, last_sync_time
    now = time.time()
    today_int = int(datetime.date.today().strftime("%Y%m%d"))

    local_request_count += 1
    local_timestamps.append(now)

    if now - last_sync_time >= sync_interval or local_request_count >= 1000:
        with stats_lock:
            local_timestamps = [t for t in local_timestamps if t >= now - 60]
            request_timestamps.extend(local_timestamps)
            while request_timestamps and request_timestamps[0] < now - 60:
                request_timestamps.pop(0)
            if today_int != last_day_reset.value:
                daily_requests.value = 0
                last_day_reset.value = today_int
            daily_requests.value += local_request_count
        local_request_count = 0
        local_timestamps = []
        last_sync_time = now

@app.route('/', method=['GET', 'POST', 'PUT', 'DELETE', 'OPTIONS'])
def get_zitat():
    global local_cache
    if not is_initialized.value or not local_cache:
        response.status = 503
        return json.dumps({"error": "数据加载中，请稍后再试"}, ensure_ascii=False)

    args = request.query
    c_list = args.getall('c')
    encode = args.get('encode', '').lower()
    max_len = int(args.get('max_length', 0) or 0) or None
    min_len = int(args.get('min_length', 0) or 0) or None
    select_selector = args.get('select', '.hitokoto')

    if (min_len is not None and min_len < 0) or (max_len is not None and max_len < 0):
        response.status = 400
        return json.dumps({"error": "长度不能为负数"}, ensure_ascii=False)

    target_data = local_cache['all']
    if c_list:
        filtered = []
        for c in c_list:
            if c in local_cache['categories']:
                filtered.extend(local_cache['categories'][c])
        if not filtered:
            response.status = 404
            return json.dumps({"error": "分类无数据"}, ensure_ascii=False)
        target_data = filtered

    if min_len is not None or max_len is not None:
        target_data = [it for it in target_data
                       if (min_len is None or it[5] >= min_len) and
                          (max_len is None or it[5] <= max_len)]
        if not target_data:
            response.status = 404
            return json.dumps({"error": "无符合长度条件的数据"}, ensure_ascii=False)

    if not target_data:
        response.status = 404
        return json.dumps({"error": "无匹配数据"}, ensure_ascii=False)

    data_len = len(target_data)
    if not c_list and min_len is None and max_len is None:
        indices_pool = local_cache['random_indices']['all']
        if not indices_pool:
            indices_pool = [random.randint(0, data_len - 1)
                            for _ in range(min(1000, data_len))]
            local_cache['random_indices']['all'] = indices_pool
        selected_idx = indices_pool.pop()
        indices_pool.insert(0, random.randint(0, data_len - 1))
        selected = target_data[selected_idx]
    else:
        selected = target_data[random.randint(0, data_len - 1)]

    if config.enable_stats:
        threading.Thread(target=update_request_stats, daemon=True).start()

    if encode == 'text' or encode == 'txt':
        response.content_type = 'text/plain; charset=utf-8'
        return selected[2]
    elif encode == 'js':
        escaped = selected[2].replace('\\', '\\\\').replace('"', '\\"').replace('\n', '\\n').replace('\r', '\\r')
        js_code = f'(function zitat(t,s){{try{{let e=document.querySelectorAll(s);e&&e.length&&(e[0].textContent=t);}}catch(e){{}}}})("{escaped}","{select_selector}");'
        response.content_type = 'application/javascript; charset=utf-8'
        return js_code
    elif encode == 'json':
        response.content_type = 'application/json'
        return json.dumps({
            'id': selected[0], 'type': selected[1], 'hitokoto': selected[2],
            'from': selected[3], 'from_who': selected[4], 'length': selected[5], 'uid': selected[6]
        }, ensure_ascii=False)
    else:
        response.content_type = 'application/json'
        return json.dumps({'hitokoto': selected[2], 'from': selected[3], 'from_who': selected[4]}, ensure_ascii=False)

@app.route('/admin', method='POST')
def admin_interface():
    auth_header = request.headers.get('Authorization')
    if not auth_header or auth_header != f"Bearer {config.ADMIN_KEY}":
        response.status = 401
        return json.dumps({"error": "未授权访问"}, ensure_ascii=False)

    try:
        data = json.load(request.body)
    except Exception:
        response.status = 400
        return json.dumps({"error": "无效 JSON"}, ensure_ascii=False)

    action = data.get('action')
    resp = {"action": action, "success": True}

    # ---------- 1. 获取系统统计 ----------
    if action == 'stats':
        try:
            now = time.time()
            with stats_lock:
                recent = [t for t in request_timestamps if t >= now - 60]
                qps = len(recent) // 60
                total = daily_requests.value
            # 分类数量
            categories = {}
            if local_cache and 'categories' in local_cache:
                for k, v in local_cache['categories'].items():
                    categories[k] = len(v)
            resp['data'] = {
                "cache_size": len(local_cache['all']) if local_cache else 0,
                "current_qps": qps,
                "requests_today": total,
                "categories": categories,
                "enable_stats": config.enable_stats,
                "max_qps": config.max_qps,
                "db_config": {k: v for k, v in config.db_config.items() if k != 'password'}
            }
        except Exception as e:
            resp.update(success=False, message=str(e))

    # ---------- 2. 刷新内存缓存 ----------
    elif action == 'refresh_cache':
        try:
            load_to_memory()
            resp['message'] = "缓存已刷新（含索引池）"
        except Exception as e:
            resp.update(success=False, message=str(e))

    # ---------- 3. 刷新随机索引池 ----------
    elif action == 'refresh_indices':
        try:
            if local_cache:
                for k, v in local_cache['categories'].items():
                    local_cache['random_indices'][k] = [
                        random.randint(0, len(v) - 1)
                        for _ in range(min(5000, len(v) * 2))
                    ]
                local_cache['random_indices']['all'] = [
                    random.randint(0, len(local_cache['all']) - 1)
                    for _ in range(min(10000, len(local_cache['all']) * 2))
                ]
            resp['message'] = "随机索引池已刷新"
        except Exception as e:
            resp.update(success=False, message=str(e))

    # ---------- 4. 重新加载数据 ----------
    elif action == 'reload_data':
        def reload_task():
            try:
                json_data = load_json_data()
                sync_to_db(json_data)
                load_to_memory()
                print("reload_data 后台完成")
            except Exception as e:
                print("reload_data 后台错误", e)
        threading.Thread(target=reload_task, daemon=True).start()
        resp['message'] = "数据重新加载中，请稍后查看结果"

    # ---------- 5. 开关统计 ----------
    elif action == 'toggle_stats':
        config.enable_stats = not config.enable_stats
        resp['message'] = f"统计功能已{'开启' if config.enable_stats else '关闭'}"

    # ---------- 6. 设置最大 QPS ----------
    elif action == 'set_max_qps':
        max_qps = data.get('max_qps')
        if not isinstance(max_qps, int) or max_qps < 0:
            resp.update(success=False, message="max_qps 必须为非负整数")
        else:
            config.max_qps = max_qps
            resp['message'] = f"最大QPS已设置为 {max_qps}"

    # ---------- 7. 更新数据库配置 ----------
    elif action == 'update_db_config':
        new_conf = data.get('db_config')
        if not isinstance(new_conf, dict):
            resp.update(success=False, message="db_config 必须为对象")
        else:
            config.update_db_config(new_conf)
            resp['message'] = "数据库配置已更新，下次连接将生效"

    # ---------- 8. 添加一言 ----------
    elif action == 'add_hitokoto':
        required = ['hitokoto', 'from', 'type']
        missing = [f for f in required if f not in data]
        if missing:
            resp.update(success=False, message=f"缺少必填参数: {', '.join(missing)}")
            return json.dumps(resp, ensure_ascii=False)
        conn = None
        try:
            conn = pymysql.connect(**config.db_config)
            cursor = conn.cursor()
            conn.autocommit(False)
            cursor.execute("SELECT uid FROM hitokoto WHERE hitokoto=%s", (data['hitokoto'],))
            if cursor.fetchone():
                resp.update(success=False, message="一言内容已存在")
                conn.rollback()
                return json.dumps(resp, ensure_ascii=False)
            cursor.execute("SELECT MAX(id) FROM hitokoto WHERE type=%s", (data['type'],))
            new_id = (cursor.fetchone()[0] or 0) + 1
            cursor.execute("SELECT MAX(uid) FROM hitokoto")
            new_uid = (cursor.fetchone()[0] or 0) + 1
            cursor.execute("""
                INSERT INTO hitokoto
                (id, uid, type, hitokoto, length, `from`, from_who)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
            """, (new_id, new_uid, data['type'], data['hitokoto'],
                  len(data['hitokoto']), data['from'], data.get('from_who', '')))
            conn.commit()
            load_to_memory()
            resp['message'] = f"一言数据添加成功，uid: {new_uid}, id: {new_id}"
            resp['data'] = {'uid': new_uid, 'id': new_id}
        except Exception as e:
            if conn:
                conn.rollback()
            resp.update(success=False, message=str(e))
        finally:
            if conn:
                conn.close()

    # ---------- 9. 修改一言 ----------
    elif action == 'update_hitokoto':
        uid = data.get('uid')
        type_ = data.get('type')
        id_ = data.get('id')
        if uid is None and (type_ is None or id_ is None):
            resp.update(success=False, message="必须提供 uid 或 type+id")
            return json.dumps(resp, ensure_ascii=False)
        fields = {}
        for k in ['hitokoto', 'from', 'from_who', 'type']:
            if k in data:
                fields[k] = data[k]
        if not fields:
            resp.update(success=False, message="缺少可更新字段")
            return json.dumps(resp, ensure_ascii=False)
        conn = None
        try:
            conn = pymysql.connect(**config.db_config)
            cursor = conn.cursor()
            sql = "UPDATE hitokoto SET " + ", ".join(f"{k}=%s" for k in fields)
            params = list(fields.values())
            if uid is not None:
                sql += " WHERE uid=%s"
                params.append(uid)
            else:
                sql += " WHERE type=%s AND id=%s"
                params.extend([type_, id_])
            cursor.execute(sql, params)
            conn.commit()
            if cursor.rowcount == 0:
                resp.update(success=False, message="未找到匹配的数据")
            else:
                load_to_memory()
                resp['message'] = "数据修改成功"
                resp['data'] = {'uid': uid, 'id': id_, 'type': type_}
        except Exception as e:
            if conn:
                conn.rollback()
            resp.update(success=False, message=str(e))
        finally:
            if conn:
                conn.close()

    # ---------- 10. 删除一言 ----------
    elif action == 'delete_hitokoto':
        uid = data.get('uid')
        type_ = data.get('type')
        id_ = data.get('id')
        if uid is None and (type_ is None or id_ is None):
            resp.update(success=False, message="必须提供 uid 或 type+id")
            return json.dumps(resp, ensure_ascii=False)
        conn = None
        try:
            conn = pymysql.connect(**config.db_config)
            cursor = conn.cursor()
            if uid is not None:
                cursor.execute("DELETE FROM hitokoto WHERE uid=%s", (uid,))
            else:
                cursor.execute("DELETE FROM hitokoto WHERE type=%s AND id=%s", (type_, id_))
            conn.commit()
            if cursor.rowcount == 0:
                resp.update(success=False, message="未找到匹配的数据")
            else:
                load_to_memory()
                resp['message'] = "数据删除成功"
                resp['data'] = {'uid': uid, 'id': id_, 'type': type_}
        except Exception as e:
            if conn:
                conn.rollback()
            resp.update(success=False, message=str(e))
        finally:
            if conn:
                conn.close()

    # ---------- 11. 搜索相似 ----------
    elif action == 'search_hitokoto':
        keyword = data.get('keyword')
        limit = int(data.get('limit', 5))
        threshold = float(data.get('threshold', 0.6))
        if not keyword:
            resp.update(success=False, message="keyword 必填")
            return json.dumps(resp, ensure_ascii=False)
        limit = max(1, min(20, limit))
        threshold = max(0.0, min(1.0, threshold))
        try:
            results = []
            if local_cache and 'all' in local_cache:
                for item in local_cache['all']:
                    sim = difflib.SequenceMatcher(None, keyword, item[2]).ratio()
                    if sim >= threshold:
                        results.append({
                            "similarity": round(sim, 2),
                            "id": item[0],
                            "uid": item[6],
                            "type": item[1],
                            "hitokoto": item[2],
                            "from": item[3],
                            "from_who": item[4]
                        })
                results.sort(key=lambda x: x['similarity'], reverse=True)
                results = results[:limit]
            resp['data'] = results
            resp['message'] = f"找到{len(results)}条相似结果（返回前{len(results)}条）"
        except Exception as e:
            resp.update(success=False, message=str(e))

    # ---------- 12. 分类管理 ----------
    elif action == 'manage_category':
        operation = data.get('operation')
        category = data.get('category')
        new_category = data.get('new_category')
        if operation not in ['add', 'delete', 'rename'] or not category:
            resp.update(success=False, message="operation/category 必填")
            return json.dumps(resp, ensure_ascii=False)
        conn = None
        try:
            conn = pymysql.connect(**config.db_config)
            cursor = conn.cursor()
            if operation == 'add':
                cursor.execute("SELECT 1 FROM hitokoto WHERE type=%s LIMIT 1", (category,))
                if cursor.fetchone():
                    resp.update(success=False, message="分类已存在")
                else:
                    resp['message'] = f"分类 '{category}' 已添加"
            elif operation == 'delete':
                cursor.execute("DELETE FROM hitokoto WHERE type=%s", (category,))
                conn.commit()
                load_to_memory()
                resp['message'] = f"分类 '{category}' 已删除"
            elif operation == 'rename':
                if not new_category:
                    resp.update(success=False, message="new_category 必填")
                    return json.dumps(resp, ensure_ascii=False)
                cursor.execute("UPDATE hitokoto SET type=%s WHERE type=%s", (new_category, category))
                conn.commit()
                load_to_memory()
                resp['message'] = f"分类 '{category}' 已重命名为 '{new_category}'"
        except Exception as e:
            if conn:
                conn.rollback()
            resp.update(success=False, message=str(e))
        finally:
            if conn:
                conn.close()

    # ---------- 未知 action ----------
    else:
        resp.update(success=False, message="未知的 action")

    return json.dumps(resp, ensure_ascii=False)

def create_shared_socket(host, port):
    sock = gsocket.socket(gsocket.AF_INET, gsocket.SOCK_STREAM)
    sock.setsockopt(gsocket.SOL_SOCKET, gsocket.SO_REUSEADDR, 1)
    try:
        sock.setsockopt(gsocket.SOL_SOCKET, gsocket.SO_REUSEPORT, 1)
    except (AttributeError, OSError) as e:
        print(f"警告: 无法设置 SO_REUSEPORT: {e}")
    sock.bind((host, port))
    sock.listen(1024)
    return sock

def initialize_api():
    with init_lock:
        if not is_initialized.value:
            try:
                print("初始化数据库...")
                init_db()
                print("读取JSON数据...")
                json_data = load_json_data()
                print("同步到MySQL...")
                sync_to_db(json_data)
                print("加载到内存...")
                load_to_memory()
                is_initialized.value = True
                print("初始化完成")
            except Exception as e:
                print(f"初始化失败：{e}")
                traceback.print_exc()

def run_worker(sock):
    global local_cache
    while not is_initialized.value:
        time.sleep(1)
    local_cache = load_to_memory()
    if not local_cache['all']:
        print("本地缓存加载失败，退出进程")
        return
    server = WSGIServer(sock, app)
    print("工作进程启动，使用共享端口")
    server.serve_forever()

def main():
    parser = argparse.ArgumentParser(description='Zitat API 服务')
    parser.add_argument('--host', default='0.0.0.0', help='监听地址')
    parser.add_argument('--port', type=int, default=8000, help='共享端口')
    parser.add_argument('--workers', type=int,
                        default=min(multiprocessing.cpu_count(), 4),
                        help='工作进程数（默认CPU核心数，最大4）')
    parser.add_argument('--debug', action='store_true', help='调试模式')
    # 添加新的配置路径参数
    parser.add_argument('--config', type=str, 
                        help='指定配置文件路径，默认使用同目录下的api_config.yml')
    args = parser.parse_args()

    initialize_api()
    if not is_initialized.value:
        print("初始化失败，无法启动服务")
        return

    try:
        shared_sock = create_shared_socket(args.host, args.port)
        print(f"成功创建共享套接字，监听 {args.host}:{args.port}")
    except OSError as e:
        print(f"创建共享套接字失败: {e}")
        return

    workers = []
    for i in range(args.workers):
        p = Process(target=run_worker, args=(shared_sock,))
        p.start()
        workers.append(p)
        print(f"工作进程 {i+1} 已启动")

    def handle_signal(signum, frame):
        print(f"收到信号 {signum}，正在关闭所有进程...")
        for p in workers:
            p.terminate()
        shared_sock.close()
        sys.exit(0)

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    try:
        for p in workers:
            p.join()
    except KeyboardInterrupt:
        handle_signal(signal.SIGINT, None)

if __name__ == '__main__':
    main()
