"""Render the saved Spark results as a standalone page without network requests."""

import json
from html import escape
from pathlib import Path


def table(rows):
    def cell(v):
        return escape(str(v)) if v is not None else "NULL"

    headers = "".join("<th>" + escape(k) + "</th>" for k in rows[0]) if rows else ""
    cells = "".join("<tr>" + "".join("<td>" + cell(v) + "</td>" for v in r.values()) + "</tr>" for r in rows)
    return (
        '<div class="scroll"><table><thead><tr>'
        + headers
        + "</tr></thead><tbody>"
        + cells
        + "</tbody></table></div>"
    )


def render(folder):
    def load(stem):
        return json.loads((folder / f"{stem}.json").read_text(encoding="utf-8"))

    data = load("verification")
    tests = load("checks")
    all_kpi = load("sample_kpi")
    total = sum(c["matched"] for c in tests)
    scale = data.get("scaled", data["baseline"])
    base = data["baseline"]
    comp = data["comparison"]
    a, b, c, d = (comp[k] for k in ["may_before", "may_after", "june_before", "june_after"])
    proof = "一致" if data["incremental_equals_full"] else "有差异"
    content = f"""
<header><div>CommerceMart　/　Spark SQL</div><h1>电商交易与退款核对报告</h1>
<p>CommerceInsight 模拟数据　·　统计截至 2026 年 11 月 13 日　·　PySpark {base["spark"]} 本地运行</p></header>
<div class="stats"><div>查询结果相符<b>{total} / {len(tests)}</b></div><div>成功退款去重前后<b>{
        base["successful_inputs"]
    } → {base["refund_facts"]}</b></div><div>扩增后模拟订单数<b>{
        scale["input_rows"]["orders"]:,}</b></div></div>
<h2>一笔订单的两次跨月退款</h2>
<p>杭州旗舰店一笔 5 月订单在 6 月先后退款 3.25 元和 2.00 元。第一笔退款重复入库一次。按退款单号去重后，5 月支付的订单中有退款的增加 1 笔，6 月退款额增加 5.25 元。</p>
{
        table(
            [
                {"统计对象": name, "补录前": x, "补录后": y}
                for name, x, y in [
                    ("5 月支付且有退款的订单数", a["refunded_orders"], b["refunded_orders"]),
                    ("5 月销售额（元）", a["sales"], b["sales"]),
                    ("6 月退款单数", c["refund_count"], d["refund_count"]),
                    ("6 月退款金额（元）", c["refund_amount"], d["refund_amount"]),
                    ("6 月净销售额（元）", c["net_sales"], d["net_sales"]),
                ]
            ]
        )
    }
<p class="note">DWS 重算 {", ".join(data["late"]["dws_recomputed"])}。增量与全量结果{
        proof
    }，相同输入再次运行时重算 {len(data["repeat"]["dws_recomputed"])} 个月。</p>
<h2>店铺经营月报</h2><p>选择店铺可查看原始样本的整月结果。退款额按退款成功月统计，退款率按支付月统计。</p>"""
    shops = sorted({r["shop_name"] for r in all_kpi}, reverse=True)
    for index, shop in enumerate(shops):
        monthly = sorted(
            [
                r
                for r in all_kpi
                if r["shop_name"] == shop and r["category"] is None and r["period"] < "2026-11"
            ],
            key=lambda r: r["period"],
        )
        content += "<details " + ("open" if index == 0 else "") + "><summary>" + escape(shop) + "</summary>"
        content += (
            table(
                [
                    {
                        "月份": r["period"],
                        "支付单数": r["paid_orders"],
                        "销售额（元）": r["sales"],
                        "退款额（元）": r["refund_amount"],
                        "净销售额（元）": r["net_sales"],
                        "订单退款率": f"{float(r['refund_rate']):.2%}"
                        if r["refund_rate"] is not None
                        else "—",
                    }
                    for r in monthly
                ]
            )
            + "</details>"
        )
    if "scaled" in data:
        content += (
            "<h2>扩大样本后的结果</h2><p>保留两家店铺和原商品维度，为每份交易分配独立编号。下列六项实测值均为原值的 "
            + format(scale["copies"], ",")
            + " 倍。</p>"
        )
        content += table(
            [
                {"核对项": name, "原始样本": base[key], "扩增样本": scale[key]}
                for key, name in [
                    ("paid_items", "已支付明细数"),
                    ("paid_orders", "支付订单数"),
                    ("sales", "销售额（元）"),
                    ("refund_amount", "退款金额（元）"),
                    ("duplicates_removed", "移除的重复记录数"),
                    ("refund_facts", "成功退款笔数"),
                ]
            ]
        )
    content += "<h2>逐题核对 Spark SQL</h2><p>点击问题可查看查询和两组结果。基准取自杭州旗舰店的 MySQL 标准查询记录，题目中的“上个月”指 2026 年 10 月。</p>"
    for row in tests:
        title = escape(row["id"] + "　" + row["question"])
        state = "一致" if row["matched"] else "不一致"
        content += f"""<details><summary><span>{state}</span>{title}</summary><pre>{escape(row["query"])}</pre>
        <div class="grid"><div>MySQL 标准结果{table(row["expected"])}</div><div>Spark 实际结果{table(row["actual"])}</div></div></details>"""
    (folder / "index.html").write_text(PAGE.replace("CONTENT", content), encoding="utf-8")


PAGE = """<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>CommerceMart · 交易与退款核对报告</title>
<style>
*{box-sizing:border-box}body{font:15px/1.6 Arial,"PingFang SC","Microsoft YaHei",sans-serif;font-variant-numeric:tabular-nums;color:#142d42;margin:0;background:#f4f7f9}
main{max-width:980px;padding:36px 48px 68px;margin:auto;background:white}
header div,.note,span{color:#08776d;font-weight:600}h1{font-size:30px;margin:6px 0}h2{margin:34px 0 8px;font-size:21px}p{margin:7px 0 14px;color:#475a69}
.stats,.grid{display:grid;gap:20px;grid-template-columns:repeat(3,1fr)}.stats{border-block:1px solid #c4d8da;padding:20px 0;margin-top:24px;color:#466079}
b{display:block;font-size:26px;color:#113d4a}.grid{grid-template-columns:repeat(2,minmax(0,1fr));padding-bottom:16px;color:#42616b}
.scroll{overflow:auto}table{width:100%;border-collapse:collapse;white-space:nowrap;font-size:14px}td,th{border-bottom:1px solid #dee6e9;padding:8px 12px;text-align:right}th{background:#e9f3f2}td:first-child,th:first-child{text-align:left}
summary{cursor:pointer;padding:13px 0;font-weight:600}summary:hover{color:#00736a}details{border-bottom:1px solid #dfe8eb}
span{float:right;margin-left:10px}pre{background:#122d40;color:#e7fcf9;font:14px/1.6 monospace;padding:16px;white-space:pre-wrap;overflow-wrap:anywhere}
@media(max-width:660px){main{padding:24px 16px}h1{font-size:24px}.stats{font-size:12px;gap:9px}b{font-size:17px}.grid{display:block}.grid>div{margin-top:12px}}
</style><main>CONTENT</main></html>"""

if __name__ == "__main__":
    render(Path(__file__).resolve().parent / "reports")
