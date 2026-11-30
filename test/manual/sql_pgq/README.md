# OnTime 小数据正确性验证

固定样本包含 15 条边。Q1–Q4 取自 [PuppyGraph 的 OnTime 查询](https://github.com/puppygraph/ClickHouse-PuppyGraph-test/blob/main/setup/task_config/puppygraph_task.yaml)，使用 2020 年和 2020-03-12。Q3 返回机场业务 ID 以便跨引擎比较。CSV 中空字符串和 `\N` 分别表示空机号和 NULL。

两条平行航班都能在机场 200 中转，其中只有一条满足 Q2 的实际时间条件。三段行程使用同一机号 T。样本还包含跨日航班、严格时间边界和一条跨午夜的自环；错误地重复使用这条边会影响 Q3/Q4。

| 检查 | MO 3.0.11、4.2.9 | PuppyGraph 1.11.1 + ClickHouse 25.6.2.5 |
|---|---|---|
| Q1、Q2 三月路径数 | 2、1 | 2、1 |
| Q3 中转机场及机号数 | 200、12953 各 1 | 相同，并列顺序可变 |
| Q4 不同机号数 | 1 | 1 |
| 无向单自环，命名／匿名 | 1／1 行 | 2／2 行 |
| 无向双自环，命名／匿名 | 2／2 行 | 4／4 行 |

MO 4.2.9（commit `6c05e42`）还通过了 `self_loop_bench.py` 的全部四档默认数据，最大一档包含 100 万条边和 100 条自环。

PuppyGraph 的有向对照分别读到 1 条和 2 条自环。验证器依据设计文档“每条无向自环只返回一次”的判据对结果逐行计数，因此在上述 PuppyGraph 版本上以非零状态退出。

### 无向自环的重复行来源

在上述版本和图模型上运行以下查询，可以在投影前核对边的身份：

```cypher
PROFILE MATCH (a:airport)-[r:flight]-(a)
WHERE a.airport_id = 800
RETURN id(a), id(r)
```

机场 800 的两条物理自环 ID 为 13、14，另有普通边 15 指向 801。PuppyGraph 的计划中有两个 JDBC 边扫描和一个 `COMBINE`。两个扫描分别以 `src = dst` 和 `dst = src` 过滤，且都限定两个端点为 800。ClickHouse 查询日志显示两个扫描各返回 2 行，最终结果中的 `flight[13]`、`flight[14]` 各出现两次。普通边 15 在绑定起点 800 的无向匹配中只出现一次。MO 的反向分支通过 `src <> dst` 排除已由正向分支返回的自环。

openCypher 官方 TCK 在单条自环上对同一顶点变量的无向匹配也期望一行，见 [Match3 场景 12](https://github.com/opencypher/openCypher/blob/master/tck/features/clauses/match/Match3.feature#L220-L234)。

## 复验

在本目录操作。准备隔离的空 PuppyGraph、ClickHouse 和 MatrixOne。让 PuppyGraph 能用主机名 `ch` 访问 ClickHouse 的 8123 端口。ClickHouse 需要用户 `fixture`，PuppyGraph 使用用户 `puppygraph`。准备脚本只在空图上运行，并新建 `ontime_small` 数据库。使用后销毁临时容器即可清理图及数据源。

```sh
python3 -m pip install pymysql neo4j
# 按实际本机映射设置端口和临时实例密码
export CH_URL=http://127.0.0.1:8123 PG_URL=http://127.0.0.1:8081
export CH_PASSWORD=fixture PUPPYGRAPH_PASSWORD=puppygraph123
export MYSQL_TCP_PORT=6001 MYSQL_PWD=111
bash prepare_ontime_small.sh
python3 verify_ontime_small.py --bolt bolt://127.0.0.1:7687
```

单独运行 `python3 verify_ontime_small.py` 只验证 MO。该入口自行创建和清理测试库。`self_loop_bench.py --vertices 3 --case 7:3 --case 4:4 --rounds 1` 则覆盖原有基准的数据生成与查询入口。
