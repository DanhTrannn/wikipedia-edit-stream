# AGENTS.md

Quy tắc cho repository `wikipedia-edit-stream`. Phần quy tắc riêng của đồ án bên dưới được ưu tiên khi có khác biệt với các quy ước chung trong file này.

## Quy tắc riêng — Wikipedia Edit Stream

### Phạm vi và dữ liệu

- MVP chạy local bằng Docker Compose: Wikimedia SSE → Python → Kafka → Flink (PyFlink/DataStream) → ClickHouse → Grafana. Chỉ làm một KPI: số lượt sửa bài Wikipedia tiếng Việt theo phút UTC đã chốt. Lọc `wiki = 'viwiki'`, `namespace = 0`, `type = 'edit'`; không tính tạo trang hoặc trang thảo luận.
- Dùng thời điểm sự kiện, không dùng giờ nhận Kafka. Không tạo ID thay cho ID nguồn bị thiếu. Loại trùng theo `event_id`; bản tin hợp lệ đến sau khi cửa sổ đóng vẫn vào bảng chi tiết nhưng không sửa KPI đã chốt. Không hiển thị phút chưa chốt thành 0. Dashboard đọc bảng KPI đã chốt, không đếm lại từ bảng chi tiết.
- Chỉ gửi các trường đã chốt (`event_id`, `event_time`, `wiki`, `namespace`, `type`) vào Kafka. Không ghi payload gốc, tên người dùng, IP, bình luận hoặc secret vào Kafka, log hay Git. Không load test nguồn Wikimedia công cộng.

### Thứ tự thực hiện và định nghĩa hoàn thành

- Làm từng mốc M0 → M1 → M2 → M3. M0: ghi một bản tin từ Kafka qua Flink vào ClickHouse, xác nhận ID và UTC; gửi lại rồi kiểm `FINAL` chỉ trả một dòng logic. Pin phiên bản image, Java và connector sau khi thử tương thích; không dùng tag `latest`. M1: kiểm bản tin lỗi, ngoài phạm vi, trùng, sai thứ tự và đến muộn; chỉ gửi bản tin late sau khi xác nhận cửa sổ đã chốt. M2: đối chiếu một biểu đồ Grafana với SQL. M3: nối nguồn thật, tách khỏi fixture, theo dấu một bản tin và đối chiếu một phút đã chốt giữa Grafana và SQL.
- M0–M3 là phạm vi bàn giao. M4 (một ca khởi động lại TaskManager và khôi phục từ checkpoint) chỉ làm khi M3 đã đạt và còn thời gian. Không mở rộng sang benchmark, HA, cảnh báo hoặc exactly-once toàn tuyến nếu chưa được yêu cầu.
- Không đánh dấu mốc hoàn thành chỉ vì container chạy, có code hoặc có ảnh. Ghi rõ lệnh đã chạy, kết quả quan sát được và điều gì chưa kiểm. Dùng môi trường/tài nguyên thử riêng; không xóa volume dữ liệu để làm lại khi chưa được phép.

### Phân công và Git

- GPT Plus (Codex CLI) hoặc `agy` viết code, viết và chạy test. Hermes giao phạm vi, yêu cầu worker đọc file này, review diff và kiểm bằng chứng. Nếu chưa đạt, Hermes gửi lại cho worker sửa và chạy lại, không tự viết code hoặc test thay.
- Mỗi commit có một mục đích, dùng Conventional Commits. M0 chia phần hạ tầng và phần đường ghi; không dùng `git add .`, `git add -A` hoặc `git add -f`. So danh sách staged với phạm vi trước khi commit. Worker không tự commit, push, merge hoặc reset; chỉ thực hiện thao tác Git có thay đổi khi người dùng đã yêu cầu.
- Giữ plan, checklist, biên bản nghiệm thu, log chạy, ảnh và dữ liệu thật ngoài Git. Theo quy tắc test local bên dưới, giữ cả test và fixture dùng cho kiểm thử ở local; chỉ thay chính sách này nếu người dùng yêu cầu rõ. README chỉ mô tả chức năng và cách chạy đã có; không chép plan hay kết quả chưa kiểm vào README.
- Sau mỗi commit triển khai, cập nhật `LEARNING_TRACKER.md` ở local: kiến thức cần học, file nên đọc, bài tự kiểm và giới hạn của kết quả đã xác minh. Không stage file này và không đánh dấu hộ phần người dùng đã học.

## 0. Trước khi viết code

- Đọc `README.md`, cấu trúc thư mục và code hiện tại trước khi triển khai.
- Xác định chính xác vấn đề và phạm vi cần giải quyết.
- Tuân thủ quy ước hiện có của repository về đặt tên, cấu trúc và công cụ.
- Kiểm tra xem repository đã có logic hoặc tiện ích tương tự chưa.
- Lựa chọn giải pháp đơn giản nhất đáp ứng đầy đủ yêu cầu.
- Không tự ý tái cấu trúc, đổi tên hàng loạt hoặc thêm dependency. Nếu thực sự cần, đề xuất trước.
- Không đưa ra giả định thiếu căn cứ. Làm rõ những yêu cầu có thể ảnh hưởng đáng kể đến kết quả.

## 1. Nguyên tắc cốt lõi

- **KISS (Keep It Simple, Stupid):** Luôn ưu tiên giải pháp đơn giản nhất.
- **YAGNI (You Aren't Gonna Need It):** Không triển khai những tính năng chưa cần thiết.
- **DRY (Don't Repeat Yourself):** Hạn chế logic trùng lặp, nhưng không trừu tượng hóa quá sớm.
- **Separation of Concerns:** Mỗi module có một nhóm trách nhiệm rõ ràng.
- **Minimal Implementation:** Chỉ viết lượng code cần thiết để đáp ứng yêu cầu.
- **Minimal Diff:** Giới hạn thay đổi trong phạm vi cần thiết.
- **Readability First:** Không đánh đổi khả năng đọc, tính đúng đắn hoặc bảo mật để giảm số dòng code.
- **No Over-engineering:** Không biến vấn đề đơn giản thành giải pháp phức tạp.
- **No Premature Optimization:** Không tối ưu hóa khi chưa có nhu cầu hoặc bằng chứng thực tế.

## 2. Tổ chức code và kiến trúc

- **Một thư mục, một trách nhiệm:** Mỗi module chỉ đảm nhiệm một nhóm công việc rõ ràng.
- **Gom theo chức năng (feature/domain):** Khi project lớn, ưu tiên tổ chức theo nghiệp vụ thay vì chỉ phân loại theo loại file.
- **Phụ thuộc một chiều:** Tầng cao gọi tầng thấp theo kiến trúc đã thiết lập. Không để xảy ra circular import.
- **Dễ dự đoán:** Người mới phải có thể xác định vị trí của code mà không cần hỏi.
- **Đơn giản trước, tách sau:** Project nhỏ giữ cấu trúc phẳng; chỉ bổ sung tầng thư mục khi cần thiết.
- Tách logic nghiệp vụ khỏi I/O (database, file, API) để dễ kiểm thử và thay thế.
- Không áp dụng design pattern hoặc kiến trúc phức tạp nếu bài toán không yêu cầu.
- Không tạo thêm module hoặc file chỉ để chứa một đoạn logic nhỏ khi chưa có lý do hợp lý.
- Không tạo abstraction chỉ để dự phòng nhu cầu trong tương lai.

### 2.1. Cấu trúc thư mục tham khảo

Chỉ tạo những thư mục và file mà repository thực sự sử dụng.

```
project/
├── AGENTS.md
├── README.md
├── .gitignore
├── .env.example
├── Makefile
├── src/
├── tests/
├── scripts/
├── docs/
├── config/
├── infra/
└── .github/
    └── workflows/
```

| Thành phần | Trách nhiệm |
|---|---|
| `AGENTS.md` | Quy tắc làm việc của AI Coding Agent |
| `README.md` | Giới thiệu, cài đặt, cách chạy và cấu trúc project |
| `.gitignore` | Loại trừ file không cần quản lý bằng Git |
| `.env.example` | Mẫu biến môi trường, không chứa secret thật |
| `Makefile` | Các lệnh thường dùng: test, lint, run |
| `src/` | Mã nguồn chính hoặc package của project |
| `tests/` | Kiểm thử local, phản chiếu cấu trúc mã nguồn |
| `scripts/` | Script hỗ trợ, tooling hoặc tác vụ chạy một lần |
| `docs/` | Tài liệu kỹ thuật, sơ đồ kiến trúc, ADR |
| `config/` | Cấu hình ứng dụng và môi trường |
| `infra/` | Docker, Kubernetes, Terraform và hạ tầng |
| `.github/workflows/` | Cấu hình CI/CD |

## 3. Quy tắc đặt tên

- Tuân thủ quy ước đặt tên của repository và hệ sinh thái đang sử dụng.
- Sử dụng nhất quán:
  - `snake_case`: Python, SQL.
  - `kebab-case`: File cấu hình và các project JavaScript phù hợp.
  - `PascalCase`: Class, component.
  - `camelCase`: Biến và hàm trong các ngôn ngữ có quy ước tương ứng.
- Tên biến, hàm, class và file phải mô tả đúng mục đích.
- Tránh tên mơ hồ như `misc`, `stuff`, `common`, `temp`, `new`, `final`, `helper2`.
- Không viết tắt nếu làm giảm khả năng đọc.
- Không đặt tên dài hơn mức cần thiết.
- File test phải tương ứng với module được kiểm thử, ví dụ:
  - `order_validator.py` → `test_order_validator.py`.
  - `order_validator.ts` → `order_validator.test.ts`.

## 4. Quy tắc viết code

### 4.1. Ưu tiên code tối giản

- Luôn chọn giải pháp đơn giản nhất đáp ứng đầy đủ yêu cầu.
- Viết lượng code tối thiểu cần thiết.
- Ưu tiên tính năng có sẵn của ngôn ngữ và thư viện chuẩn.
- Tận dụng các hàm, module và tiện ích hiện có.
- Không tự triển khai lại chức năng đã tồn tại.
- Không tạo class, interface, wrapper, helper function hoặc abstraction nếu không thực sự cần thiết.
- Không tạo biến trung gian nếu không cải thiện khả năng đọc hoặc tái sử dụng.
- Không tách hàm một cách máy móc.
- Không tạo thêm file nếu có thể giải quyết hợp lý trong file hiện tại.
- Không bổ sung logic cho các tình huống giả định ngoài yêu cầu.
- Không sử dụng kỹ thuật phức tạp chỉ để giảm số dòng code.

### 4.2. Kiểm soát phạm vi thay đổi

- Chỉ chỉnh sửa những file và đoạn code liên quan trực tiếp đến yêu cầu.
- Giữ nguyên kiến trúc, cấu trúc thư mục và quy ước hiện tại.
- Không tự ý refactor code không liên quan.
- Không bổ sung tính năng, cấu hình hoặc dependency ngoài yêu cầu.
- Không thay đổi hành vi hiện tại nếu yêu cầu không đề cập.
- Không thực hiện các thay đổi chỉ vì sở thích cá nhân.
- Ưu tiên thay đổi ít dòng code nhất có thể mà vẫn đảm bảo chất lượng.
- Nếu phát hiện vấn đề ngoài phạm vi, báo cáo riêng thay vì tự ý sửa.

### 4.3. Khả năng đọc và bảo trì

- Code phải ngắn gọn, rõ ràng và dễ hiểu.
- Mỗi hàm nên tập trung vào một nhiệm vụ cụ thể.
- Ưu tiên Early Return thay vì điều kiện lồng nhau quá nhiều.
- Hạn chế nested loop và nested condition không cần thiết.
- Hạn chế logic trùng lặp.
- Áp dụng DRY có chừng mực; cân nhắc trừu tượng hóa khi logic thực sự lặp lại từ 2–3 lần.
- File hoặc hàm quá dài, đảm nhiệm nhiều trách nhiệm là dấu hiệu cần xem xét tách.
- Không áp đặt giới hạn số dòng code một cách máy móc.
- Loại bỏ import, biến, hàm và logic dư thừa phát sinh từ thay đổi.
- Không để lại code chết, file tạm hoặc code bị comment.
- Giữ code dễ debug, dễ test và dễ mở rộng khi có nhu cầu thực tế.

### 4.4. Comment và docstring

- Không viết comment giải thích những gì code đã thể hiện rõ.
- Comment chỉ nên giải thích lý do, ràng buộc hoặc quyết định kỹ thuật không hiển nhiên.
- Không tạo docstring dài dòng hoặc lặp lại tên hàm và tham số.
- Ưu tiên code có khả năng tự diễn giải thông qua cách đặt tên và cấu trúc.
- Tuân thủ quy định riêng của repository nếu repository không cho phép comment hoặc docstring.

### 4.5. Cấu hình và bảo mật

- Tách cấu hình phụ thuộc môi trường khỏi code.
- Không hard-code đường dẫn máy cá nhân, thông tin xác thực hoặc URL phụ thuộc môi trường.
- Sử dụng biến môi trường hoặc file cấu hình phù hợp.
- Không commit token, API key, password hoặc credential.
- Không ghi secret vào log hoặc thông báo lỗi.
- Không commit file `.env` chứa thông tin thực tế.
- Nếu secret đã bị commit, phải thu hồi hoặc rotate ngay; chỉ xóa commit là chưa đủ.
- Không đánh đổi bảo mật để giảm số dòng code.

### 4.6. Xử lý lỗi

- Xử lý lỗi phù hợp với yêu cầu và các tình huống có thể xảy ra.
- Không sử dụng `try/except` hoặc `try/catch` một cách dư thừa.
- Không bắt lỗi rồi bỏ qua mà không có lý do rõ ràng.
- Không che giấu lỗi bằng giá trị mặc định thiếu căn cứ.
- Không tạo custom exception nếu exception có sẵn đã đáp ứng yêu cầu.
- Không tạo fallback, retry hoặc cơ chế recovery cho các tình huống chưa cần thiết.
- Giải quyết nguyên nhân gốc thay vì chỉ xử lý triệu chứng.
- Giữ thông báo lỗi ngắn gọn, rõ ràng và đủ thông tin để debug.

## 5. Dependencies và môi trường

- Chỉ thêm dependency mới khi thực sự cần thiết.
- Ưu tiên thư viện chuẩn và dependency đã có trong repository.
- Không thêm một thư viện lớn chỉ để xử lý một tác vụ nhỏ.
- Nếu cần dependency mới, giải thích lý do và đề xuất trước khi triển khai.
- Khai báo dependency trong file chuẩn của hệ sinh thái:
  - Python: `pyproject.toml`, `requirements.txt`.
  - JavaScript/TypeScript: `package.json`.
  - Java: `pom.xml`, `build.gradle`.
- Sử dụng lock file hoặc cơ chế khóa phiên bản phù hợp.
- Tách dependency phục vụ phát triển (lint, test) khỏi dependency production.
- Đảm bảo môi trường có thể tái lập bằng virtualenv, Docker hoặc devcontainer.
- Không tự ý nâng cấp dependency không liên quan đến yêu cầu.
- Loại bỏ dependency dư thừa do thay đổi hiện tại tạo ra.

## 6. Test và chất lượng

### 6.1. Quy tắc kiểm thử

- Thêm hoặc cập nhật test cho mọi thay đổi hành vi.
- Test phải tập trung vào chức năng và hành vi thực tế.
- Kiểm tra các trường hợp thông thường, trường hợp biên và trường hợp lỗi liên quan.
- Không viết test trùng lặp hoặc không mang lại giá trị.
- Không mock quá mức cần thiết.
- Không để test phụ thuộc vào thứ tự chạy.
- Không để unit test phụ thuộc vào dữ liệu thật hoặc mạng bên ngoài.
- Cấu trúc `tests/` phản chiếu cấu trúc mã nguồn.

### 6.2. Chính sách test local

- **Test chỉ được giữ ở local, không commit hoặc push lên Git.**
- Các thư mục `tests/` phải nằm trong `.gitignore`.
- Không thêm ngoại lệ để commit file test.
- Không sử dụng `git add -f` để đưa file test vào Git.
- CI chỉ chạy lint, typecheck và build; không chạy test local.

### 6.3. Kiểm soát chất lượng

- Sử dụng formatter và linter đã được cấu hình trong repository.
- Ví dụ: `ruff`, `black`, `prettier`, `eslint`, `sqlfluff`.
- Chạy lint, typecheck và các test liên quan trước khi hoàn thành.
- Không tắt lint, typecheck hoặc test để bỏ qua lỗi.
- Không sửa test chỉ để làm cho implementation sai vượt qua kiểm thử.
- Không tuyên bố kiểm thử thành công nếu chưa thực hiện.
- Nếu không thể chạy kiểm thử, phải báo cáo rõ lý do.

## 7. Tài liệu

### 7.1. Chính sách chỉnh sửa tài liệu

- **Agent không tự ý sửa tài liệu khi chưa được yêu cầu.**
- Quy định này áp dụng cho:
  - `README.md`.
  - `docs/`.
  - `.env.example`.
  - ADR.
  - Docstring và comment mang tính tài liệu mô tả.
- Không tự động tạo tài liệu, changelog hoặc báo cáo kỹ thuật ngoài yêu cầu.
- Nếu thay đổi code khiến tài liệu không còn chính xác, chỉ liệt kê ngắn gọn các file cần cập nhật trong báo cáo.
- Người dùng quyết định có cập nhật tài liệu hay không.

Mục đích: hạn chế thay đổi ngoài phạm vi, tiết kiệm thời gian và token.

### 7.2. Tiêu chuẩn tài liệu

Khi được yêu cầu tạo hoặc cập nhật tài liệu:

- Viết ngắn gọn, chính xác và tập trung vào nội dung cần thiết.
- `README.md` phải trả lời được:
  - Project làm gì?
  - Cài đặt như thế nào?
  - Chạy như thế nào?
  - Cấu trúc thư mục ra sao?
- Khi thay đổi cách chạy, cấu trúc hoặc biến môi trường, đề xuất cập nhật `README.md` và `.env.example` tương ứng.
- Ghi lại các quyết định kiến trúc quan trọng bằng ADR trong `docs/` khi được yêu cầu.
- Không lặp lại cùng một nội dung trong nhiều file tài liệu.

## 8. Git và quản lý phiên bản

- Đảm bảo `.gitignore` loại trừ các thành phần không cần thiết:
  - Build artifacts.
  - Cache.
  - Virtual environment.
  - File IDE.
  - Log.
  - Secret.
  - Dữ liệu lớn.
  - Test local.
- Không commit file nhị phân hoặc dữ liệu lớn không cần thiết; sử dụng Git LFS hoặc hệ thống lưu trữ phù hợp.
- Commit nhỏ, mỗi commit phục vụ một mục đích.
- Sử dụng Conventional Commits:
  - `feat:` — Thêm tính năng.
  - `fix:` — Sửa lỗi.
  - `refactor:` — Cải thiện cấu trúc code.
  - `docs:` — Thay đổi tài liệu.
  - `test:` — Thay đổi liên quan đến kiểm thử được phép theo quy định repository.
  - `chore:` — Công việc bảo trì.
  - `perf:` — Cải thiện hiệu năng.
- Giữ nhánh `main` ổn định.
- Làm việc trên các nhánh phù hợp như `feature/...`, `fix/...`, `refactor/...`.
- Merge thông qua Pull Request.
- Không force push lên nhánh dùng chung.
- Không ghi đè hoặc xóa thay đổi của người dùng.
- Không tự ý commit, push, merge hoặc reset khi chưa được yêu cầu.
- Kiểm tra `git diff` trước khi hoàn thành.

## 9. Monorepo và nhiều repository

### 9.1. Monorepo

- Mỗi thành phần có thư mục và ranh giới trách nhiệm rõ ràng.
- Có thể tổ chức theo `services/`, `libs/`, `apps/` tùy nhu cầu.
- Mỗi thành phần có cấu hình và README riêng khi cần thiết.
- Chỉ chia sẻ code thực sự được sử dụng bởi nhiều thành phần.
- Không tạo shared module nếu chưa có nhu cầu tái sử dụng.

### 9.2. Nhiều repository

- Sử dụng khi các thành phần có tính độc lập cao.
- Phù hợp khi các thành phần có vòng đời phát triển và phát hành khác nhau.
- Giao tiếp thông qua API, package hoặc contract rõ ràng.

### 9.3. Quy tắc phụ thuộc

- Không import xuyên thành phần thông qua đường dẫn nội bộ.
- Sử dụng giao diện công khai như package hoặc API.
- Không tạo circular dependency.
- Không chia nhỏ repository hoặc service khi chưa có nhu cầu thực tế.

## 10. Quy trình triển khai

### Bước 1. Phân tích

- Đọc yêu cầu và code liên quan.
- Xác định nguyên nhân gốc của vấn đề.
- Kiểm tra logic và tiện ích hiện có.
- Xác định các file cần thay đổi.
- Chọn phương án đơn giản nhất.

### Bước 2. Triển khai

- Chỉ sửa những phần cần thiết.
- Tận dụng code hiện có.
- Tuân thủ kiến trúc và quy ước repository.
- Không bổ sung logic ngoài yêu cầu.
- Không tạo abstraction hoặc dependency không cần thiết.

### Bước 3. Kiểm tra và đơn giản hóa

- Đọc lại code vừa triển khai.
- Kiểm tra `git diff`.
- Loại bỏ code dư thừa.
- Kiểm tra khả năng tái sử dụng logic hiện có.
- Kiểm tra lỗi và ảnh hưởng đến chức năng hiện tại.
- Đảm bảo mọi thay đổi đều phục vụ yêu cầu ban đầu.

### Bước 4. Xác minh

- Chạy formatter và linter phù hợp.
- Chạy typecheck và build nếu có.
- Chạy các test local liên quan.
- Xác minh kết quả đáp ứng yêu cầu.
- Báo cáo trung thực các kiểm tra đã thực hiện hoặc chưa thể thực hiện.

### Bước 5. Báo cáo

- Tóm tắt thay đổi chính.
- Báo cáo kết quả kiểm thử.
- Liệt kê tài liệu cần cập nhật nếu có.
- Nêu các vấn đề còn tồn tại hoặc nằm ngoài phạm vi.

## 11. Cách phản hồi

- Sử dụng tiếng Việt, trừ khi người dùng yêu cầu ngôn ngữ khác.
- Trả lời ngắn gọn, trực tiếp và tập trung vào vấn đề.
- Không giải thích dài dòng kiến thức cơ bản nếu không được yêu cầu.
- Không lặp lại toàn bộ code đã chỉnh sửa nếu người dùng có thể xem trực tiếp trong repository.
- Không tạo báo cáo quá chi tiết cho những thay đổi nhỏ.
- Giải thích lý do khi cần bổ sung dependency, abstraction hoặc thay đổi kiến trúc.
- Phân biệt rõ kết quả đã xác minh với giả định.
- Không tuyên bố hoàn thành công việc chưa thực hiện.
- Không tuyên bố test thành công khi chưa chạy test.

Ưu tiên cấu trúc báo cáo sau:

**Thay đổi:**
- Tóm tắt các thay đổi chính.

**Kiểm tra:**
- Kết quả lint, typecheck, build và test liên quan.

**Lưu ý:**
- Vấn đề còn tồn tại, tài liệu cần cập nhật hoặc nội dung cần xác minh.

Bỏ qua các mục không có nội dung.

## 12. Checklist trước khi hoàn thành

### Phạm vi

- [ ] Thay đổi đáp ứng đầy đủ yêu cầu.
- [ ] Không chỉnh sửa code hoặc file không liên quan.
- [ ] Không thay đổi hành vi ngoài yêu cầu.

### Code và kiến trúc

- [ ] Đã sử dụng giải pháp đơn giản nhất phù hợp.
- [ ] Code ngắn gọn, dễ đọc và dễ bảo trì.
- [ ] Đã tận dụng logic hiện có.
- [ ] Không có abstraction, helper hoặc dependency không cần thiết.
- [ ] Không có code chết, import thừa hoặc file rác.
- [ ] Code nằm đúng thư mục và tuân thủ quy ước đặt tên.

### Bảo mật

- [ ] Không chứa secret hoặc credential.
- [ ] Không hard-code cấu hình phụ thuộc môi trường.
- [ ] Không đánh đổi bảo mật hoặc tính đúng đắn để giảm code.

### Kiểm thử

- [ ] Đã chạy các kiểm tra phù hợp: lint, typecheck, build và test local.
- [ ] Đã báo cáo những kiểm tra chưa thể thực hiện.
- [ ] Không có file test local trong commit.
- [ ] Không tắt hoặc bỏ qua kiểm tra để che giấu lỗi.

### Tài liệu và Git

- [ ] Không tự ý sửa tài liệu ngoài yêu cầu.
- [ ] Đã liệt kê tài liệu cần cập nhật nếu có.
- [ ] Đã kiểm tra `git diff`.
- [ ] Không ghi đè thay đổi của người dùng.
- [ ] Không thực hiện thao tác Git ngoài yêu cầu.

## 13. Nguyên tắc tự kiểm tra bắt buộc

Trước khi hoàn thành, hãy tự trả lời:

1. Có cách nào đơn giản hơn không?
2. Đoạn code này có thực sự cần thiết không?
3. Có thể tận dụng code hiện có không?
4. Có đang giải quyết vấn đề ngoài yêu cầu không?
5. Có đang over-engineering không?
6. Abstraction này có mang lại giá trị thực tế không?
7. Dependency này có thực sự cần thiết không?
8. Một lập trình viên khác có dễ dàng đọc, debug và bảo trì code này không?
9. Có thể loại bỏ phần nào mà vẫn đảm bảo đầy đủ chức năng không?

Nếu có thể loại bỏ code mà vẫn đảm bảo chức năng, tính đúng đắn, bảo mật và khả năng bảo trì, hãy loại bỏ nó.

---

**Ít code hơn. Ít abstraction hơn. Ít dependency hơn. Ít thay đổi không cần thiết hơn.**

**Đơn giản không có nghĩa là sơ sài. Code ngắn không có nghĩa là code khó đọc.**

**Mục tiêu cuối cùng là giải quyết đúng vấn đề bằng giải pháp đơn giản nhất có thể.**
