import os
os.environ["FEISHU_APP_ID"] = "cli_a5eeb3ad3837100b"
os.environ["FEISHU_APP_SECRET"] = "ftLZbDJOzDxSx0xiigALNev1tgHTvR4V"
import datalibro_backend as db
file_id = "GjeGbuZiAoAu7axZpQMcbn9cnUf"
db.read_config_file(file_id)
import requests
from datetime import datetime, timedelta
import json
import pandas as pd
import numpy as np
import os
import time
import re
import gzip
from io import BytesIO
import pytz
import traceback
import datalibro_utils as du
import yaml
import tablemaster as tm
from datalibro_backend import DataSyncUtils

# 获取环境变量
# 环境变量，用于区分生产和测试环境，默认测试环境
PRODUCTION = os.getenv("PRODUCTION", "False")
# 飞书通知用户ID， 默认该脚本负责人
USER_ID = os.getenv("USER_ID", "72d929ff")  # Jeff
# 脚本名称, 默认为当前脚本文件名
SCRIPT_NAME = os.getenv("SCRIPT_NAME", os.path.basename(__file__))
# 飞书通知群组ID， 默认data team告警组
CHAT_ID = os.getenv("CHAT_ID", "oc_cf2b38ee8b31dc089cef9637312ffa0e")
# 成功通知开关, 默认关闭
NOTIFICATION_ENABLED = os.getenv("NOTIFICATION_ENABLED", "True")

# 定义FeishuConfig类
class FeishuConfig:
    def __init__(self, app_id, app_secret):
        self.feishu_app_id = app_id
        self.feishu_app_secret = app_secret

def read_feishu_data():
    """
    读取Chewy PO销售数据
    """
    # 使用现有的配置
    feishu_cfg = FeishuConfig(os.getenv("FEISHU_APP_ID", "cli_a5eeb3ad3837100b"), 
                              os.getenv("FEISHU_APP_SECRET", "ftLZbDJOzDxSx0xiigALNev1tgHTvR4V"))
    # 定义Chewy PO销售表的Sheet Address
    sheet_address = ['UYY1sFJbghciRSthxMOcMtktnG6', 'b436db!A:K']
    # 读取销售表
    df_sales = tm.fs_read_df(sheet_address=sheet_address, feishu_cfg=feishu_cfg)
    
    # 仅保留前11列，丢弃后续可能的脏数据列
    expected_headers = [
        'SPS订单号', '下单时间', 'SKU', '接单数量', '单价', 'MC',
        'Trade Term 27%', '活动费用 1%', '净收入', '净利润', '是否开发票'
    ]
    keep_cols = min(len(expected_headers), df_sales.shape[1])
    df_sales = df_sales.iloc[:, :keep_cols]
    df_sales.columns = expected_headers[:keep_cols]
    
    # 去除SPS订单号为空的数据行（包括空字符串和NaN）
    df_sales = df_sales[df_sales['SPS订单号'].notna() & (df_sales['SPS订单号'].astype(str).str.strip() != '')]
    # 重置索引
    df_sales = df_sales.reset_index(drop=True)
    
    print(f"成功读取飞书数据，共 {len(df_sales)} 行")
    print(f"列名: {list(df_sales.columns)}")
    
    return df_sales


def add_time_cols(df, date_col):
    """
    添加时间维度列
    """
    date_series = pd.to_datetime(df[date_col])
    df['Day'] = date_series.dt.date
    df['Year'] = date_series.dt.strftime('%Y').astype(str)
    df['Month'] = date_series.dt.strftime('%Y-%m').astype(str)
    df['Week'] = date_series.apply(get_week_string)
    df['Quarter'] = date_series.apply(get_quarter_string)


def get_week_string(date):
    """
    获取周字符串格式
    """
    date = pd.to_datetime(date)
    previous_monday = date - pd.Timedelta(days=date.weekday())
    return previous_monday.strftime('%YW%W')


def get_quarter_string(date):
    """
    获取季度字符串格式
    """
    year = date.year
    if date.month in [1, 2, 3]:
        return f"{year}Q1"
    elif date.month in [4, 5, 6]:
        return f"{year}Q2"
    elif date.month in [7, 8, 9]:
        return f"{year}Q3"
    else:
        return f"{year}Q4"


def clean_and_transform_data(df):
    """
    数据清洗和转换函数
    将飞书数据清洗并转换为与common.ads_all_daily_sales一致的格式
    """
    # 1. 选择需要的列，根据飞书表格结构
    required_columns = ['下单时间', 'SKU', '接单数量', '净收入']
    
    # 检查必要的列是否存在
    missing_columns = [col for col in required_columns if col not in df.columns]
    if missing_columns:
        raise ValueError(f"缺少必要的列: {missing_columns}")
    
    # 选择需要的列
    df_clean = df[required_columns].copy()
    
    # 2. 去除SKU后的"-CW"尾缀
    df_clean['SKU'] = df_clean['SKU'].astype(str).str.replace('-CW$', '', regex=True)
    
    # 3. 处理日期格式
    df_clean['下单时间'] = pd.to_datetime(df_clean['下单时间'], errors='coerce')
    df_clean = df_clean.dropna(subset=['下单时间'])  # 删除无效日期
    
    # 4. 处理数值列
    df_clean['接单数量'] = pd.to_numeric(df_clean['接单数量'], errors='coerce')
    df_clean['净收入'] = pd.to_numeric(df_clean['净收入'].astype(str).str.replace('$', '').str.replace(',', ''), errors='coerce')
    
    # 删除无效数值
    df_clean = df_clean.dropna(subset=['接单数量', '净收入'])
    
    # 5. 对相同日期的相同SKU，销量和净收进行聚合
    df_clean = df_clean.groupby(['下单时间', 'SKU']).agg({
        '接单数量': 'sum',
        '净收入': 'sum'
    }).reset_index()
    
    # 6. 补充完整维度列，将数据处理为与501底common.ads_all_daily_sales一致的格式
    # 使用与df_clean相同的索引，确保常量列正确广播
    df_final = pd.DataFrame(index=df_clean.index)
    
    # 基础字段映射
    df_final['channel'] = 'chewy_po'
    df_final['country'] = 'US'
    df_final['date'] = df_clean['下单时间'].dt.date  # 转换为日期格式
    df_final['sku'] = df_clean['SKU']
    df_final['customer_type'] = 'unknown'
    df_final['currency'] = 'USD'
    df_final['channel_sku'] = 'unknown'
    df_final['sales_qty'] = df_clean['接单数量']
    df_final['ori_net_sales'] = df_clean['净收入']
    df_final['store_id'] = 'unknown'
    df_final['operation_leader'] = 'unknown'
    df_final['operation'] = 'unknown'
    df_final['exchange_rate'] = 1
    df_final['usd_net_sales'] = df_clean['净收入']
    df_final['ori_sales_amount'] = np.nan
    df_final['usd_sales_amount'] = np.nan
    df_final['rundate'] = datetime.now().strftime("%Y-%m-%d")
    
    # 添加时间维度列
    add_time_cols(df_final, 'date')
    
    # 使用get_sku_extra()映射其他字段（简化：单次调用，无重试）
    try:
        current_path = google_service_account()
        df_final = du.get_sku_extra(
            df_final,
            ['product_line', 'product_type', 'scu', 'connected', 'series', 'brand', 'model', 'sku_code', 'new_product'],
            service_account_path=current_path
        )
    except Exception as e:
        print(f"Warning: Failed to get sku extra information: {e}")
        # 如果获取失败，填充默认值
        df_final['product_line'] = 'unknown'
        df_final['product_type'] = 'unknown'
        df_final['scu'] = 'unknown'
        df_final['connected'] = 'unknown'
        df_final['series'] = 'unknown'
        df_final['brand'] = 'unknown'
        df_final['model'] = 'unknown'
        df_final['sku_code'] = 'unknown'
        df_final['new_product'] = 'unknown'
    
    return df_final

def google_service_account():
    """
    生成google_api_authentication
    """
    data = db.read_fs_file(file_id='LdmsbbAPiovsZNxgBPAcMloZnDf', file_type='json')
    filename = 'service_account.json'
    with open(filename, 'w') as f:
        json.dump(data, f)
    current_path = os.getcwd() + '/service_account.json'
    return current_path

def filter_recent_30_days_data(df):
    """
    过滤出近30天的数据
    """
    try:
        # 获取当前日期
        current_date = datetime.now().date()
        # 计算30天前的日期
        thirty_days_ago = current_date - timedelta(days=30)
        
        print(f"过滤数据: 保留 {thirty_days_ago} 至 {current_date} 的数据")
        
        # 确保date列是日期类型
        df['date'] = pd.to_datetime(df['date']).dt.date
        
        # 过滤近30天的数据
        df_filtered = df[df['date'] >= thirty_days_ago].copy()
        
        print(f"原始数据: {len(df)} 行")
        print(f"过滤后数据: {len(df_filtered)} 行")
        
        return df_filtered
        
    except Exception as e:
        print(f"❌ 过滤近30天数据失败: {str(e)}")
        return df


def update_recent_30_days_data(df):
    """
    仿照VC脚本的方式更新近30天的数据
    """
    try:
        print("正在更新近30天的数据...")
        
        # 1. 过滤近30天的数据
        df_filtered = filter_recent_30_days_data(df)
        
        if df_filtered.empty:
            print("⚠️ 近30天内没有数据需要更新")
            return True
        
        # 2. 获取数据库配置
        tidb_config = db.get_tidb_config(
            file_id=file_id, 
            table_name="dwd_chewy_po_daily_sales", 
            config_name="multi_channel_internal"
        )
        
        # 3. 使用update方法更新数据（仿照VC脚本的方式）
        print("正在更新数据到数据库...")
        inserted_count, duration, batch_warnings = DataSyncUtils.parallel_write_to_db(
            data=df_filtered,
            db_config=tidb_config,
            batch_size=2000,
            max_workers=10,
            primary_keys=["date", "sku"],
            insert_method='update'  # 使用update方法，自动处理重复数据
        )
        
        print(f"✅ 数据更新成功: 处理 {inserted_count} 行，耗时 {duration:.2f} 秒")
        
        if batch_warnings:
            print(f"⚠️ 警告信息: {batch_warnings}")
            # 不抛出异常，只记录警告
        
        return True
        
    except Exception as e:
        print(f"❌ 更新数据到数据库失败: {str(e)}")
        import traceback
        traceback.print_exc()
        return False


def save_to_database(df):
    """
    将清洗后的数据保存到数据库（只更新近30天的数据）
    """
    return update_recent_30_days_data(df)


def main():
    """
    主函数：完整的数据清洗和保存流程（仿照VC脚本的方式）
    """
    try:
        # 仅保留数据清洗与保存流程
        current_path = google_service_account()
        # 1. 读取飞书数据
        print("\n📥 正在读取飞书数据...")
        df_raw = read_feishu_data()
        print(f"✅ 成功读取飞书数据，共 {len(df_raw)} 行")
        
        # 1.1 原始数据验证（已取消）

        # 2. 数据清洗和转换
        print("\n🔄 正在进行数据清洗和转换...")
        df_cleaned = clean_and_transform_data(df_raw)
        print(f"✅ 数据清洗完成，共 {len(df_cleaned)} 行")
        
        # 3. 清洗后数据验证（已取消）
        
        # 4. 显示清洗后的数据样例
        print("\n📋 清洗后的数据样例：")
        print(df_cleaned.head())
        
        
        # 6. 保存到数据库（仿照VC脚本的update方式）
        if update_recent_30_days_data(df_cleaned):
            print("\n✅ 数据清洗和保存完成！")
        else:
            print("\n❌ 数据保存失败！")
        
        return df_cleaned
        
    except Exception as e:
        print(f"❌ 数据处理过程中出现错误: {str(e)}")
        import traceback
        traceback.print_exc()
        return None


if __name__ == "__main__":
    # 仅保留直接运行主流程
    
    result = main()
    if result is not None:
        print("\n✅ 数据上传更新完成！")
    else:
        print("\n❌ 数据上传更新失败！")


