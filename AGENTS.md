# AGENTS.md

Quy tắc cho repository `wikipedia-edit-stream`. Quy tắc riêng của đồ án được ưu tiên nếu có xung đột với quy tắc chung.

## 1. Quy tắc riêng — Wikipedia Edit Stream

### 1.1. Phạm vi và dữ liệu

- MVP chạy local bằng Docker Compose: Wikimedia SSE → Python → Kafka → Flink (PyFlink/DataStream) → ClickHouse → Grafana.
- Chỉ triển khai một KPI: số lượt sửa bài Wikipedia tiếng Việt theo phút UTC đã chốt. Lọc `wiki = 'viwiki'`, `namespace = 0`, `type = 'edit'`; không tính tạo trang hoặc trang thảo luận.
- Sử dụng event time, không dùng giờ nhận Kafka. Không tự tạo ID khi thiếu ID nguồn. Deduplicate theo `event_id`.
- Event hợp lệ đến sau khi cửa sổ đóng vẫn được ghi vào bảng chi tiết nhưng không thay đổi KPI đã chốt.
- Không hiển thị phút chưa chốt thành 0. Dashboard đọc bảng KPI đã chốt, không tính lại từ bảng chi tiết.
- Kafka chỉ nhận `event_id`, `event_time`, `wiki`, `namespace`, `type`.
- Không ghi payload gốc, username, IP, bình luận hoặc secret vào Kafka, log hay Git. Không load test nguồn Wikimedia công cộng.

### 1.2. Milestone và tiêu chí hoàn thành

Thực hiện tuần tự M0 → M1 → M2 → M3.

| Mốc | Tiêu chí nghiệm thu |
|---|---|
| M0 | Ghi một event từ Kafka qua Flink vào ClickHouse; xác nhận ID và UTC. Gửi lại event và kiểm tra `FINAL` chỉ trả một dòng logic. Pin phiên bản image, Java và connector sau khi xác minh tương thích; không dùng tag `latest`. |
| M1 | Kiểm tra event lỗi, ngoài phạm vi, trùng, sai thứ tự và đến muộn. Chỉ gửi late event sau khi xác nhận cửa sổ đã chốt. |
| M2 | Đối chiếu một biểu đồ Grafana với kết quả SQL. |
| M3 | Kết nối nguồn thật, tách khỏi fixture; theo dấu một event và đối chiếu một phút đã chốt giữa Grafana và SQL. |
| M4 | Khởi động lại TaskManager và xác minh khôi phục từ checkpoint. Chỉ thực hiện nếu M3 đã đạt và còn thời gian. |

- Phạm vi bàn giao là M0–M3. Không mở rộng sang benchmark, HA, cảnh báo hoặc exactly-once toàn tuyến nếu chưa được yêu cầu.
- Không đánh dấu hoàn thành chỉ vì có code, container chạy hoặc có ảnh.
- Ghi rõ lệnh đã chạy, kết quả quan sát được và nội dung chưa xác minh.
- Sử dụng môi trường/tài nguyên thử riêng. Không xóa volume dữ liệu khi chưa được phép.

### 1.3. Phân công Agent

- GPT Plus (Codex CLI) hoặc `agy`: triển khai code, viết và chạy test.
- Hermes: giao phạm vi, yêu cầu worker đọc `AGENTS.md`, review diff và kiểm tra bằng chứng nghiệm thu.
- Nếu chưa đạt, Hermes giao lại worker sửa và kiểm thử; không tự viết code hoặc test thay worker.
- Worker không tự commit, push, merge hoặc reset. Chỉ thực hiện thao tác Git có thay đổi khi người dùng yêu cầu.

### 1.4. Git và tài liệu local

- Mỗi commit có một mục đích, sử dụng Conventional Commits. M0 tách commit hạ tầng và đường ghi dữ liệu.
- Không dùng `git add .`, `git add -A` hoặc `git add -f`. Đối chiếu danh sách staged files với phạm vi trước khi commit.
- Giữ plan, checklist, biên bản nghiệm thu, log, ảnh, fixture local, harness cũ và dữ liệu thật ngoài Git.
- Chỉ track unit test sử dụng dữ liệu tổng hợp trong `tests/unit/`.
- README chỉ mô tả chức năng và cách chạy thực tế; không chứa plan hoặc kết quả chưa xác minh.
- Sau mỗi commit triển khai, cập nhật `LEARNING_TRACKER.md` ở local: kiến thức cần học, file nên đọc, bài tự kiểm và giới hạn của kết quả đã xác minh. Không stage file này hoặc đánh dấu hộ phần người dùng đã học.

## 2. Nguyên tắc triển khai

- **KISS, YAGNI:** Chọn giải pháp đơn giản nhất đáp ứng đầy đủ yêu cầu; không triển khai tính năng dự phòng.
- **DRY:** Tận dụng logic hiện có, hạn chế trùng lặp nhưng không trừu tượng hóa quá sớm.
- **Separation of Concerns:** Mỗi module có trách nhiệm rõ ràng.
- **Minimal Implementation, Minimal Diff:** Chỉ viết code và thay đổi những gì cần thiết.
- **Readability First:** Không đánh đổi khả năng đọc, tính đúng đắn, bảo mật hoặc khả năng bảo trì để giảm số dòng.
- Không over-engineering, premature optimization hoặc áp dụng design pattern khi chưa cần thiết.

Trước khi triển khai:

- Đọc `README.md`, cấu trúc repository và code liên quan.
- Xác định vấn đề, nguyên nhân gốc, phạm vi và logic có thể tái sử dụng.
- Tuân thủ kiến trúc, quy ước đặt tên và công cụ hiện có.
- Không giả định thiếu căn cứ; làm rõ yêu cầu có ảnh hưởng đáng kể đến kết quả.
- Không tự ý refactor, đổi tên hàng loạt, thay đổi kiến trúc hoặc thêm dependency. Nếu cần, giải thích và đề xuất trước.
- Không thay đổi hành vi ngoài yêu cầu. Báo cáo riêng các vấn đề ngoài phạm vi.

## 3. Kiến trúc và tổ chức code

- Mỗi thư mục/module có trách nhiệm rõ ràng, vị trí code dễ dự đoán.
- Project nhỏ giữ cấu trúc phẳng; project lớn ưu tiên tổ chức theo feature/domain.
- Tách logic nghiệp vụ khỏi I/O như database, file và API.
- Phụ thuộc một chiều theo kiến trúc hiện có; không circular import/dependency.
- Không tạo module, file, service, shared layer hoặc abstraction khi chưa có nhu cầu thực tế.
- Chỉ tạo các thành phần repository thực sự sử dụng:

| Thành phần | Trách nhiệm |
|---|---|
| `AGENTS.md` | Quy tắc Agent |
| `README.md` | Giới thiệu, cài đặt, cách chạy, cấu trúc |
| `.gitignore` | File không quản lý bằng Git |
| `.env.example` | Mẫu cấu hình không chứa secret |
| `Makefile` | Lệnh test, lint, run thường dùng |
| `src/` | Mã nguồn |
| `tests/` | Kiểm thử |
| `scripts/` | Tooling, tác vụ hỗ trợ |
| `docs/` | Tài liệu kỹ thuật, sơ đồ, ADR |
| `config/` | Cấu hình |
| `infra/` | Hạ tầng |
| `.github/workflows/` | CI/CD |

### Monorepo và nhiều repository

- Monorepo: phân chia trách nhiệm qua `services/`, `libs/`, `apps/` khi phù hợp; mỗi thành phần có cấu hình và README riêng nếu cần.
- Chỉ chia sẻ code thực sự được nhiều thành phần sử dụng.
- Chỉ tách repository/service khi có tính độc lập hoặc nhu cầu về vòng đời phát triển, phát hành.
- Giao tiếp qua API, package hoặc contract công khai; không import xuyên thành phần qua đường dẫn nội bộ.

## 4. Quy chuẩn code

### 4.1. Đặt tên

- Tuân thủ quy ước repository và hệ sinh thái:
  - `snake_case`: Python, SQL.
  - `kebab-case`: file cấu hình, project JavaScript phù hợp.
  - `PascalCase`: class, component.
  - `camelCase`: biến/hàm trong ngôn ngữ có quy ước tương ứng.
- Tên rõ nghĩa, vừa đủ dài; không viết tắt khó hiểu hoặc dùng tên mơ hồ như `misc`, `stuff`, `common`, `temp`, `new`, `final`, `helper2`.
- Tên file test tương ứng module được kiểm thử, ví dụ `order_validator.py` → `test_order_validator.py`, `order_validator.ts` → `order_validator.test.ts`.

### 4.2. Implementation và khả năng bảo trì

- Ưu tiên thư viện chuẩn, tính năng ngôn ngữ và tiện ích hiện có; không tự viết lại chức năng đã tồn tại.
- Không tạo class, interface, wrapper, helper, biến trung gian, abstraction hoặc file nếu không cải thiện chức năng, khả năng đọc hay tái sử dụng.
- Không tách hàm máy móc, bổ sung logic cho tình huống giả định hoặc dùng kỹ thuật phức tạp chỉ để giảm số dòng.
- Mỗi hàm tập trung một nhiệm vụ; ưu tiên early return, hạn chế nesting và nested loop không cần thiết.
- Cân nhắc abstraction khi logic thực sự lặp lại 2–3 lần; không áp dụng DRY máy móc.
- Xem xét tách hàm/file khi có quá nhiều trách nhiệm; không áp đặt giới hạn số dòng.
- Giữ code dễ đọc, debug, test, bảo trì và mở rộng khi có nhu cầu.
- Loại bỏ import, biến, hàm, logic dư thừa, code chết, code bị comment và file tạm phát sinh từ thay đổi.
- Chỉ chỉnh sửa phần liên quan trực tiếp; không refactor hoặc thay đổi vì sở thích cá nhân.

### 4.3. Comment và docstring

- Code ưu tiên tự diễn giải qua tên và cấu trúc.
- Comment chỉ giải thích lý do, ràng buộc hoặc quyết định không hiển nhiên.
- Không viết comment/docstring dài dòng, lặp lại code, tên hàm hoặc tham số.
- Tuân thủ quy định riêng nếu repository hạn chế comment/docstring và chính sách tài liệu tại mục 7.

### 4.4. Xử lý lỗi

- Xử lý các tình huống lỗi thực tế; ưu tiên giải quyết nguyên nhân gốc.
- Không lạm dụng `try/except`, `try/catch`, custom exception, fallback, retry hoặc recovery.
- Không nuốt lỗi hoặc che giấu lỗi bằng giá trị mặc định thiếu căn cứ.
- Ưu tiên exception có sẵn; thông báo lỗi ngắn, rõ và đủ để debug.

## 5. Dependencies, môi trường và bảo mật

- Chỉ thêm dependency thực sự cần thiết; ưu tiên thư viện chuẩn và dependency hiện có.
- Giải thích và đề xuất trước khi thêm dependency. Không dùng thư viện lớn cho tác vụ nhỏ hoặc nâng cấp dependency ngoài phạm vi.
- Khai báo dependency trong file chuẩn (`pyproject.toml`, `requirements.txt`, `package.json`, `pom.xml`, `build.gradle`...).
- Khóa phiên bản phù hợp; tách development/test dependency khỏi production.
- Đảm bảo môi trường tái lập được bằng virtualenv, Docker hoặc devcontainer.
- Loại bỏ dependency dư thừa phát sinh từ thay đổi.
- Tách cấu hình phụ thuộc môi trường khỏi code; dùng biến môi trường hoặc file cấu hình phù hợp.
- Không hard-code đường dẫn cá nhân, credential hoặc URL phụ thuộc môi trường.
- Không commit secret, token, API key, password hoặc `.env` thật; không làm lộ chúng qua log/thông báo lỗi.
- Nếu secret đã bị commit, phải thu hồi hoặc rotate ngay; chỉ xóa commit là chưa đủ.
- Không đánh đổi bảo mật hoặc tính đúng đắn để đơn giản hóa code.

## 6. Kiểm thử và chất lượng

- Thêm hoặc cập nhật test cho mọi thay đổi hành vi.
- Test hành vi thực tế, trường hợp thông thường, trường hợp biên và lỗi liên quan.
- Không viết test dư thừa, mock quá mức hoặc phụ thuộc thứ tự chạy.
- Cấu trúc test phản chiếu mã nguồn.
- CI chạy Ruff và pytest trên `tests/unit/`; unit test chỉ dùng dữ liệu tổng hợp, không gọi mạng, dữ liệu hoặc dịch vụ thật.
- Harness cũ ở cấp gốc `tests/`, fixture local, log và bằng chứng nghiệm thu nằm ngoài Git. Không force-add test.
- Sử dụng formatter, linter và công cụ chất lượng đã cấu hình trong repository.
- Chạy lint, typecheck, build và test liên quan khi phù hợp.
- Không tắt kiểm tra, bỏ qua lỗi hoặc sửa test để implementation sai vượt qua kiểm thử.
- Chỉ báo test thành công khi đã chạy thực tế; nêu rõ kiểm tra chưa thực hiện và lý do.

## 7. Tài liệu

- Không tự ý tạo hoặc chỉnh sửa tài liệu khi chưa được yêu cầu, gồm `README.md`, `docs/`, `.env.example`, ADR, comment/docstring mang tính tài liệu, changelog và báo cáo kỹ thuật.
- Nếu thay đổi code khiến tài liệu không còn chính xác, liệt kê file cần cập nhật để người dùng quyết định.
- Khi được yêu cầu cập nhật:
  - Viết ngắn gọn, chính xác, không lặp nội dung giữa nhiều file.
  - README mô tả project làm gì, cách cài đặt, cách chạy và cấu trúc.
  - Đề xuất cập nhật README/`.env.example` khi thay đổi cách chạy, cấu trúc hoặc biến môi trường.
  - Ghi quyết định kiến trúc quan trọng bằng ADR trong `docs/` khi được yêu cầu.
- Tuân thủ ngoại lệ riêng của đồ án về `LEARNING_TRACKER.md`.

## 8. Git và quản lý phiên bản

- `.gitignore` phải loại trừ build artifact, cache, virtualenv, file IDE, log, secret, dữ liệu lớn và test local không được phép track.
- Không commit file nhị phân hoặc dữ liệu lớn không cần thiết; sử dụng Git LFS hoặc hệ thống lưu trữ phù hợp khi cần.
- Commit nhỏ, một mục đích, theo Conventional Commits: `feat`, `fix`, `refactor`, `docs`, `test`, `chore`, `perf`.
- Giữ `main` ổn định; sử dụng nhánh phù hợp như `feature/...`, `fix/...`, `refactor/...`; merge qua Pull Request.
- Không force push nhánh dùng chung, ghi đè hoặc xóa thay đổi của người dùng.
- Không tự ý commit, push, merge hoặc reset.
- Kiểm tra `git diff` trước khi hoàn thành và tuân thủ quy tắc staging tại mục 1.

## 9. Quy trình triển khai và nghiệm thu

1. **Phân tích:** Đọc yêu cầu và code, xác định nguyên nhân gốc, phạm vi, file liên quan, logic có thể tái sử dụng và giải pháp đơn giản nhất.
2. **Triển khai:** Chỉ thay đổi phần cần thiết, tuân thủ kiến trúc và các quy tắc trên.
3. **Review:** Kiểm tra code và `git diff`, loại bỏ phần dư thừa, đánh giá lỗi, khả năng tái sử dụng và ảnh hưởng đến hành vi hiện tại.
4. **Xác minh:** Chạy formatter, lint, typecheck, build và test phù hợp; đối chiếu với tiêu chí hoàn thành.
5. **Báo cáo:** Tóm tắt thay đổi, kết quả kiểm tra, tài liệu cần cập nhật và vấn đề còn tồn tại.

### Checklist trước khi hoàn thành

- [ ] Đáp ứng đầy đủ yêu cầu và tiêu chí nghiệm thu; không thay đổi ngoài phạm vi.
- [ ] Giải pháp đơn giản nhất; đã tận dụng code hiện có.
- [ ] Code rõ ràng, dễ đọc, debug, test và bảo trì; đúng cấu trúc, quy ước đặt tên.
- [ ] Mọi abstraction, helper, dependency và đoạn code mới đều cần thiết.
- [ ] Không có code chết, import thừa, file rác hoặc over-engineering.
- [ ] Không chứa secret, hard-code cấu hình môi trường hoặc đánh đổi tính đúng đắn/bảo mật.
- [ ] Đã chạy các kiểm tra phù hợp; báo cáo phần chưa kiểm và không vô hiệu hóa kiểm tra.
- [ ] Không commit test local ngoài `tests/unit/` hoặc chỉnh sửa tài liệu ngoài yêu cầu.
- [ ] Đã kiểm tra diff; không ghi đè thay đổi người dùng hoặc thực hiện Git ngoài yêu cầu.

Nếu có thể loại bỏ code mà vẫn giữ đầy đủ chức năng, tính đúng đắn, bảo mật và khả năng bảo trì, hãy loại bỏ.

## 10. Cách phản hồi

- Sử dụng tiếng Việt, trừ khi được yêu cầu ngôn ngữ khác.
- Ngắn gọn, trực tiếp, tập trung vào vấn đề; không giải thích kiến thức cơ bản khi chưa được hỏi.
- Không lặp toàn bộ code nếu người dùng có thể xem trong repository.
- Không tạo báo cáo dài cho thay đổi nhỏ.
- Giải thích lý do khi cần thêm dependency, abstraction hoặc thay đổi kiến trúc.
- Phân biệt kết quả đã xác minh với giả định. Không tuyên bố hoàn thành hoặc test thành công khi chưa thực hiện.

Cấu trúc báo cáo ưu tiên:

**Thay đổi:** Tóm tắt nội dung chính.

**Kiểm tra:** Kết quả lint, typecheck, build, test và nghiệm thu liên quan.

**Lưu ý:** Giới hạn, vấn đề còn tồn tại, tài liệu cần cập nhật hoặc nội dung chưa xác minh.

Bỏ qua mục không có nội dung.

---

**Ít code, ít abstraction, ít dependency, ít thay đổi không cần thiết.**

**Đơn giản không có nghĩa là sơ sài. Code ngắn không có nghĩa là khó đọc.**

**Giải quyết đúng vấn đề bằng giải pháp đơn giản nhất có thể.**