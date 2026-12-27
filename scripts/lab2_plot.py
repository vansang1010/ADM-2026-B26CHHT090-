"""Render the Lab 2 student-designed hourly AVG(cnt) query as a bar chart."""
import json

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

from common import ROOT


def main():
    report = ROOT / 'reports/lab2'
    rows = json.loads((report / 'query.json').read_text(encoding='utf-8'))['hourly']
    if len(rows) != 24 or sum(row['n'] for row in rows) != 17544:
        raise ValueError('Hourly query data is incomplete for the selected synthetic source')
    winner = max(rows, key=lambda row: (row['avg_cnt'], -row['hr']))
    plt.rcParams.update({'font.family': 'Times New Roman', 'font.size': 12})
    fig, ax = plt.subplots(figsize=(10, 4.8))
    colors = ['#df7b25' if row['hr'] == winner['hr'] else '#2f6d9a' for row in rows]
    ax.bar([row['hr'] for row in rows], [row['avg_cnt'] for row in rows], color=colors)
    ax.set_xticks(range(24))
    ax.set_xlabel('Giờ trong ngày (0–23)')
    ax.set_ylabel('AVG(cnt), lượt/giờ')
    ax.set_title('Lượt thuê trung bình theo giờ — dữ liệu mô phỏng')
    ax.set_ylim(0, winner['avg_cnt'] * 1.25)
    ax.grid(axis='y', alpha=0.25)
    ax.set_axisbelow(True)
    ax.annotate(f"Cao nhất: {winner['avg_cnt']:.2f}",
                (winner['hr'], winner['avg_cnt']), xytext=(winner['hr'] - 4, winner['avg_cnt'] + 20),
                arrowprops={'arrowstyle': '->'})
    fig.tight_layout()
    path = report / 'hourly_avg.png'
    fig.savefig(path, dpi=180)
    plt.close(fig)
    print(f'Wrote {path.name}; highest hour={winner["hr"]}, AVG(cnt)={winner["avg_cnt"]}')


if __name__ == '__main__':
    main()
