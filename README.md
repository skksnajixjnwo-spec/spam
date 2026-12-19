# Telegram Notice Dashboard

Website quản lý gửi **thông báo đến các nhóm bạn quản lý hoặc đã được cho phép nhận tin**.

## Tính năng
- Đăng nhập trang quản trị bằng `DASHBOARD_PASSWORD`.
- Xác thực tài khoản Telegram cá nhân qua mã đăng nhập và mật khẩu 2FA nếu có.
- Lưu username/ID các nhóm nhận thông báo.
- Thêm/xóa nhóm, soạn và gửi thông báo.
- Nhật ký gửi tin.
- Nhận diện link thư mục `https://t.me/addlist/...`; việc mở link và chấp nhận tham gia nhóm vẫn do chủ tài khoản xác nhận trong Telegram.

## Giới hạn quan trọng
- Link `t.me/addlist/...` là lời mời thư mục, không phải API để tự động tham gia mọi nhóm.
- Ứng dụng không tự tham gia nhóm hàng loạt, không gửi vào nhóm lạ không đồng ý, và không né giới hạn chống spam của Telegram.
- Chỉ thêm đích nhận tin mà bạn quản lý hoặc đã được quản trị viên cho phép.
- Telegram có thể giới hạn hoặc thu hồi quyền tài khoản nếu gửi tin không mong muốn.

## Chạy thử
1. Cài Python 3.10+.
2. `pip install -r requirements.txt`
3. Tạo biến môi trường:
   - `APP_SECRET`: chuỗi ngẫu nhiên dài.
   - `DASHBOARD_PASSWORD`: mật khẩu đăng nhập website.
   - `TELEGRAM_API_ID` và `TELEGRAM_API_HASH`: lấy tại https://my.telegram.org
4. `python app.py`
5. Mở `http://localhost:5000`.

## Đưa lên Render
- Tạo Web Service từ GitHub hoặc tải source lên repo.
- Build: `pip install -r requirements.txt`
- Start: `gunicorn app:app --workers 1 --threads 4 --timeout 120`
- Thêm đủ Environment Variables như trên.
- **Lưu ý:** Render filesystem mặc định có thể không bền vững. Phiên Telethon và SQLite cần persistent disk hoặc VPS; không nên dùng web service ephemeral cho phiên đăng nhập lâu dài.

## Bảo mật
- Không gửi OTP, mật khẩu 2FA, API Hash hoặc session file cho người khác.
- Dùng HTTPS, mật khẩu quản trị mạnh và không chia sẻ trang quản trị.
- Đây là bộ khung triển khai; nên bổ sung persistent storage, CSRF protection và mã hóa session trước khi dùng thực tế.
